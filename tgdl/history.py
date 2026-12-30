"""Durable downloaded-message ledger, independent of local media retention."""

from __future__ import annotations

import errno
import hashlib
import os
import sqlite3
import stat
import time
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from tgdl.download_ledger import (
    accounting_confirmed, accounting_process_available, accounting_schema_current, accounting_write,
    abandon_publication_event, failed_publication_accounting, finish_publication_event,
    forget_publication_veto, initialize_publication_events, invalidate_publication_event,
    prepare_publication_event, publication_vetoed, record_gap, remember_publication_veto,
    retire_publication_event,
)
from tgdl.paths import prepare_data_dir
from tgdl.publication_marker import defer_marker_removal, marker_identity
from tgdl.temp_cleanup import _lock as lock_file, _unlock as unlock_file

# Windows may deny new opens during a delete or while a reader denies sharing.
# Finite delays: a real ACL denial is not proof that a publisher has gone away.
MARKER_OPEN_DELAYS = (0.01, 0.03, 0.07, 0.14)


class MarkerOpenDeferred(Exception):
    """A single open was inconclusive. The async caller owns the bounded retry."""

    def __init__(self, error: OSError):
        super().__init__(str(error))
        self.error = error


def _can_retry_marker_open(exc: OSError) -> bool:
    code = getattr(exc, "winerror", None)
    # Path.open uses the Windows CRT, which may report just EACCES.
    return (code in (5, 32, 33, 303)
            or (code is None and os.name == "nt" and exc.errno == errno.EACCES))


_DEFAULT_BUSY_TIMEOUT_MS = 30_000
_REALTIME_BUSY_TIMEOUT_MS = 25
_UNREADABLE_RETRY_SECONDS = (3600, 6 * 3600, 24 * 3600)
_UNREADABLE_LIMIT = len(_UNREADABLE_RETRY_SECONDS) + 1
PUSH_RECHECK_SECONDS = 90
_MEDIA_RETRY_SECONDS = (3600, 6 * 3600, 24 * 3600)
_MEDIA_ALTERNATE_SECONDS = 90
_SERVER_DEFERRAL_LIMIT = 3
_SERVER_DEFERRAL_NOT_HELD = """
    AND NOT EXISTS (SELECT 1 FROM media_server_deferrals s
         WHERE s.peer_id={peer} AND s.message_id={message} AND s.stopped=1)
"""
_MONITOR_HOLD_REASONS = frozenset(("paused", "cancelled"))
_MONITOR_NOT_HELD = """
    AND NOT EXISTS (SELECT 1 FROM monitor_file_controls h
         WHERE h.peer_id={peer} AND h.message_id={message} AND h.reason IS NOT NULL)
"""
_MEDIA_NOT_READY = """
    AND NOT EXISTS (SELECT 1 FROM media_timeout_retry r
         WHERE r.peer_id={peer} AND r.message_id={message}
           AND (r.retry_after IS NULL OR (r.retry_after>?
               AND NOT (r.fallback_until>? AND r.fallback_from<>?
                        AND r.fallback_token IS NULL))))
"""

def default_history_path() -> Path:
    """Use the portable data folder, or the installed user's writable data."""
    return prepare_data_dir() / "tgdl_download_history.sqlite3"


@dataclass(frozen=True)
class PendingMedia:
    peer_id: int
    message_id: int
    target: str
    title: str
    kind: str
    base: str


@dataclass(frozen=True)
class PushRecheck(PendingMedia):
    """A live dispatch may claim only this exact first miss, never a later rung."""
    first_deadline: float


@dataclass(frozen=True)
class CommentDiscovery:
    # Legacy fully discovered prefix. Work above it can be registered out of
    # order, so newest-first needs independent exclusive cursors for two gaps.
    discovered: int = 0
    historical_before: int = 0
    latest: int = 0
    live_upper: int = 0
    live_before: int = 0
    cycle: int = 0


@dataclass(frozen=True)
class UnreadableRetry:
    misses: int
    delay_seconds: int | None


@dataclass(frozen=True)
class MediaRetry:
    rounds: int
    delay_seconds: int | None
    alternate_window: bool = False

    def text(self) -> str:
        if self.delay_seconds is None:
            return "已停止自动重试，可在「下载重试」手动重试"
        delay = f"{self.delay_seconds // 3600} 小时后重试"
        return "允许已配置的备用账号尝试一次，否则 " + delay if self.alternate_window else delay


@dataclass(frozen=True)
class ServerDeferral:
    streak: int
    stopped: bool


class RealtimeSelectionUnavailable(Exception):
    """The optional queue turn could not read or acquire a claim immediately."""


class DownloadHistory:
    """SQLite history keyed by Telegram peer ID and message ID.

    A row means the media was successfully saved at least once. Removing the
    file after cloud backup does not remove the row.
    """

    def __init__(self, path: Path | None = None, *,
                 busy_timeout_ms: int = _DEFAULT_BUSY_TIMEOUT_MS) -> None:
        self.path = Path(path) if path is not None else default_history_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._busy_timeout_ms = max(0, int(busy_timeout_ms))
        self._completion_accounting = False
        self._completion_schema_cookie: int | None = None
        # Only unresolved local vetoes; bounded and retired after real business commit.
        self._completion_veto: dict[str, tuple[int, int]] = {}
        self._connection = sqlite3.connect(
            self.path, timeout=self._busy_timeout_ms / 1_000, check_same_thread=False,
        )
        try:
            self._init_schema()
        except BaseException:
            self._connection.close()
            raise

    def _init_schema(self) -> None:
        with self._lock, self._connection:
            # Serialize the PRAGMA/ALTER pairs across separate connections.
            self._connection.execute("BEGIN IMMEDIATE")
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS downloaded_media (
                    peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    original_path TEXT NOT NULL,
                    saved_at TEXT NOT NULL,
                    PRIMARY KEY (peer_id, message_id)
                )"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS realtime_publication (
                    peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    token TEXT NOT NULL, account_id TEXT NOT NULL, kind TEXT NOT NULL,
                    path TEXT NOT NULL, identity TEXT NOT NULL,
                    PRIMARY KEY (peer_id, message_id)
                )"""
            )
            def initialize_accounting():
                initialize_publication_events(self._connection)
                self._completion_schema_cookie = self._connection.execute("PRAGMA schema_version").fetchone()[0]

            self._completion_accounting = accounting_process_available() and accounting_write(
                self._connection, initialize_accounting, phase="schema_init")
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS scan_state (
                    peer_id INTEGER PRIMARY KEY,
                    completed_id INTEGER NOT NULL DEFAULT 0,
                    upper_id INTEGER NOT NULL DEFAULT 0,
                    cursor_id INTEGER NOT NULL DEFAULT 0,
                    direction TEXT NOT NULL DEFAULT 'newest',
                    media_types TEXT NOT NULL DEFAULT ''
                )"""
            )
            columns = {row[1] for row in self._connection.execute("PRAGMA table_info(scan_state)")}
            if "media_types" not in columns:
                self._connection.execute(
                    "ALTER TABLE scan_state ADD COLUMN media_types TEXT NOT NULL DEFAULT ''"
                )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS scan_failures (
                    peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    PRIMARY KEY(peer_id, message_id)
                )"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS pending_media (
                    peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    target TEXT NOT NULL,
                    title TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    base TEXT NOT NULL,
                    PRIMARY KEY (peer_id, message_id)
                )"""
            )
            # A raw group message is a comment only for the source whose
            # canonical discussion root was verified in this account/enrollment.
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS comment_routes (
                    peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL, route TEXT NOT NULL,
                    PRIMARY KEY (peer_id,message_id,route)
                )"""
            )
            self._connection.execute(
                """CREATE TRIGGER IF NOT EXISTS remove_comment_routes
                   AFTER DELETE ON pending_media BEGIN
                       DELETE FROM comment_routes
                       WHERE peer_id=OLD.peer_id AND message_id=OLD.message_id;
                   END"""
            )
            if "post_id" not in {
                row[1] for row in self._connection.execute("PRAGMA table_info(comment_routes)")
            }:
                self._connection.execute(
                    "ALTER TABLE comment_routes ADD COLUMN post_id INTEGER NOT NULL DEFAULT 0"
                )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS comment_discovery (
                    route TEXT PRIMARY KEY, discovered INTEGER NOT NULL,
                    historical_before INTEGER NOT NULL DEFAULT 0,
                    latest INTEGER NOT NULL DEFAULT 0,
                    live_upper INTEGER NOT NULL DEFAULT 0,
                    live_before INTEGER NOT NULL DEFAULT 0,
                    cycle INTEGER NOT NULL DEFAULT 0
                )"""
            )
            discovery_columns = {col[1] for col in self._connection.execute("PRAGMA table_info(comment_discovery)")}
            for col in ("historical_before", "latest", "live_upper", "live_before", "cycle"):
                if col not in discovery_columns:
                    self._connection.execute(
                        f"ALTER TABLE comment_discovery ADD COLUMN {col} INTEGER NOT NULL DEFAULT 0"
                    )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS comment_threads (
                    route TEXT NOT NULL, post_id INTEGER NOT NULL,
                    completed INTEGER NOT NULL DEFAULT 0,
                    upper_id INTEGER NOT NULL DEFAULT 0,
                    offset_id INTEGER NOT NULL DEFAULT 0,
                    due REAL NOT NULL DEFAULT 0,
                    PRIMARY KEY(route,post_id)
                )"""
            )
            self._connection.execute(
                """CREATE INDEX IF NOT EXISTS comment_threads_due
                   ON comment_threads(route,due,post_id)"""
            )
            pending_columns = {
                row[1] for row in self._connection.execute("PRAGMA table_info(pending_media)")
            }
            if "comment_only" not in pending_columns:
                # Older comment previews did not record independent direct discovery.
                # Keep routed entries on the authorized post path until seen directly.
                self._connection.execute(
                    "ALTER TABLE pending_media ADD COLUMN comment_only INTEGER NOT NULL DEFAULT 0"
                )
                self._connection.execute(
                    """UPDATE pending_media SET comment_only=1
                       WHERE (peer_id,message_id) IN (SELECT peer_id,message_id FROM comment_routes)"""
                )
            if "realtime" not in pending_columns:
                self._connection.execute(
                    "ALTER TABLE pending_media ADD COLUMN realtime INTEGER NOT NULL DEFAULT 0"
                )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS realtime_cursor (
                    account_id TEXT NOT NULL, peer_id INTEGER NOT NULL,
                    epoch TEXT NOT NULL, completed_id INTEGER NOT NULL,
                    PRIMARY KEY (account_id, peer_id)
                )"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS legacy_basic_pending_media (
                    peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    target TEXT NOT NULL,
                    title TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    base TEXT NOT NULL,
                    PRIMARY KEY (peer_id, message_id)
                )"""
            )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS pending_media_target ON pending_media (target)"
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS account_scan_state (
                    account_id TEXT NOT NULL, peer_id INTEGER NOT NULL,
                    completed_id INTEGER NOT NULL DEFAULT 0,
                    upper_id INTEGER NOT NULL DEFAULT 0,
                    cursor_id INTEGER NOT NULL DEFAULT 0,
                    direction TEXT NOT NULL DEFAULT 'newest',
                    media_types TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY(account_id, peer_id))"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS download_claims (
                    peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    account_id TEXT NOT NULL, expires_at REAL NOT NULL,
                    claim_token TEXT, transfer_started INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(peer_id, message_id))"""
            )
            claim_columns = {
                row[1] for row in self._connection.execute("PRAGMA table_info(download_claims)")
            }
            if "claim_token" not in claim_columns:
                # Old live leases remain reserved until their original expiry.
                # The absence of a token makes them unusable by a new worker.
                self._connection.execute("ALTER TABLE download_claims ADD COLUMN claim_token TEXT")
            if "transfer_started" not in claim_columns:
                self._connection.execute(
                    "ALTER TABLE download_claims ADD COLUMN transfer_started INTEGER NOT NULL DEFAULT 0"
                )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS account_attempt_backoff (
                    account_id TEXT NOT NULL, peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL, retry_after REAL NOT NULL,
                    PRIMARY KEY(account_id,peer_id,message_id))"""
            )
            self._connection.execute(
                f"""CREATE TABLE IF NOT EXISTS account_unreadable_media (
                    account_id TEXT NOT NULL,
                    peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    misses INTEGER NOT NULL CHECK (misses BETWEEN 1 AND {_UNREADABLE_LIMIT}),
                    retry_after REAL,
                    CHECK ((misses = {_UNREADABLE_LIMIT} AND retry_after IS NULL)
                        OR (misses < {_UNREADABLE_LIMIT} AND retry_after IS NOT NULL)),
                    PRIMARY KEY (account_id, peer_id, message_id)
                )"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS media_timeout_retry (
                    peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    rounds INTEGER NOT NULL, retry_after REAL,
                    fallback_until REAL NOT NULL DEFAULT 0,
                    fallback_from TEXT NOT NULL DEFAULT '',
                    fallback_token TEXT,
                    PRIMARY KEY(peer_id, message_id)
                )"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS media_server_deferrals (
                    peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    streak INTEGER NOT NULL, high_water INTEGER NOT NULL,
                    variant TEXT, stopped INTEGER NOT NULL,
                    PRIMARY KEY(peer_id, message_id)
                )"""
            )
            self._connection.execute(
                """CREATE TRIGGER IF NOT EXISTS remove_server_deferrals
                   AFTER DELETE ON pending_media BEGIN
                       DELETE FROM media_server_deferrals
                       WHERE peer_id=OLD.peer_id AND message_id=OLD.message_id;
                   END"""
            )
            # Retain each manually controlled key's generation after Resume:
            # a live push from before the hold must not be able to publish.
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS monitor_file_controls (
                    peer_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    reason TEXT CHECK (reason IS NULL OR reason IN ('paused','cancelled')),
                    revision INTEGER NOT NULL,
                    PRIMARY KEY(peer_id, message_id)
                )"""
            )
            self._import_legacy_monitor_skips()
            self._connection.execute(
                """CREATE INDEX IF NOT EXISTS unreadable_media_message
                   ON account_unreadable_media(peer_id, message_id)"""
            )
            cols = {row[1] for row in self._connection.execute(
                "PRAGMA table_info(downloaded_media)"
            )}
            if "account_id" not in cols:
                self._connection.execute("ALTER TABLE downloaded_media ADD COLUMN account_id TEXT")

    def _import_legacy_monitor_skips(self) -> None:
        """Import PR #7 manual skips inside the schema transaction, not retry policy."""
        db = self._connection
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='monitor_skipped_media'"
        ).fetchone() is None:
            return
        # Keep any newer decision, including the NULL reason/revision left
        # by Continue. Keep the old table intact for rollback to PR #7.
        keys = db.execute(
            """SELECT s.peer_id,s.message_id FROM monitor_skipped_media s
               JOIN pending_media p USING (peer_id,message_id)
               WHERE NOT (p.peer_id>0 AND p.target=('-'||p.peer_id))
                 AND NOT EXISTS (SELECT 1 FROM monitor_file_controls h
                   WHERE h.peer_id=s.peer_id AND h.message_id=s.message_id)
                 AND NOT EXISTS (SELECT 1 FROM downloaded_media d
                   WHERE d.peer_id=s.peer_id AND d.message_id=s.message_id)"""
        ).fetchall()
        if keys:
            db.executemany(
                "INSERT INTO monitor_file_controls (peer_id,message_id,reason,revision) VALUES (?,?,'cancelled',1)",
                keys,
            )
            # An earlier PR #5 preview could have leased a legacy skip.
            # Revoke only newly imported leases. Do not delete publication
            # intents: existing local files still have their recovery proof.
            db.executemany("DELETE FROM download_claims WHERE peer_id=? AND message_id=?", keys)

    def scan_state(self, peer_id: int, *, account_id: str = "default") -> tuple[int, int, int, str]:
        table = "scan_state" if account_id == "default" else "account_scan_state"
        clause = "peer_id=?" if account_id == "default" else "account_id=? AND peer_id=?"
        args = (peer_id,) if account_id == "default" else (account_id, peer_id)
        with self._lock:
            row = self._connection.execute(
                f"SELECT completed_id, upper_id, cursor_id, direction FROM {table} WHERE {clause}",
                args,
            ).fetchone()
            return (int(row[0]), int(row[1]), int(row[2]), str(row[3])) if row else (0, 0, 0, "newest")

    def scan_media_types(self, peer_id: int, *, account_id: str = "default") -> str:
        table = "scan_state" if account_id == "default" else "account_scan_state"
        clause = "peer_id=?" if account_id == "default" else "account_id=? AND peer_id=?"
        args = (peer_id,) if account_id == "default" else (account_id, peer_id)
        with self._lock:
            row = self._connection.execute(
                f"SELECT media_types FROM {table} WHERE {clause}", args,
            ).fetchone()
            return str(row[0]) if row else ""

    def save_scan_state(
        self, peer_id: int, completed: int, upper: int, cursor: int,
        direction: str, media_types: str = "", *, account_id: str = "default",
    ) -> None:
        if account_id == "default":
            table = "scan_state"
            columns = "peer_id,completed_id,upper_id,cursor_id,direction,media_types"
            vals = (peer_id, completed, upper, cursor, direction, media_types)
            conflict = "peer_id"
        else:
            table = "account_scan_state"
            columns = "account_id,peer_id,completed_id,upper_id,cursor_id,direction,media_types"
            vals = (account_id, peer_id, completed, upper, cursor, direction, media_types)
            conflict = "account_id,peer_id"
        placeholders = ",".join("?" for _ in vals)
        with self._lock, self._connection:
            self._connection.execute(
                f"""INSERT INTO {table}({columns}) VALUES({placeholders})
                    ON CONFLICT({conflict}) DO UPDATE SET
                    completed_id=excluded.completed_id,upper_id=excluded.upper_id,
                    cursor_id=excluded.cursor_id,direction=excluded.direction,
                    media_types=excluded.media_types""", vals,
            )

    def _enqueue(self, item: PendingMedia, *, comment_only: bool = False) -> int:
        cursor = self._connection.execute(
            """INSERT OR IGNORE INTO pending_media
               (peer_id, message_id, target, title, kind, base, comment_only)
               SELECT ?, ?, ?, ?, ?, ?, ?
               WHERE NOT EXISTS (
                   SELECT 1 FROM downloaded_media
                   WHERE peer_id=? AND message_id=?
               )""",
            (item.peer_id, item.message_id, item.target, item.title,
             item.kind, item.base, int(comment_only), item.peer_id, item.message_id),
        )
        if cursor.rowcount or item.peer_id <= 0 or item.target == f"-{item.peer_id}":
            return cursor.rowcount

        if not comment_only:
            # A scan or genuine push independently observed the group message.
            # Preserve its verified post route as well as allowing direct group work.
            self._connection.execute(
                """UPDATE pending_media SET comment_only=0,target=?,title=?,kind=?,base=?
                   WHERE peer_id=? AND message_id=? AND comment_only=1""",
                (item.target, item.title, item.kind, item.base, item.peer_id, item.message_id),
            )

        # An untyped legacy basic-group row can occupy the positive key of
        # a Channel with the same raw ID. Archive specifically identifiable
        # rows before replacing them; do not guess about ambiguous old IDs.
        archived = self._connection.execute(
            """INSERT OR IGNORE INTO legacy_basic_pending_media
               SELECT peer_id,message_id,target,title,kind,base FROM pending_media
               WHERE peer_id=? AND message_id=? AND target=('-'||peer_id)
               AND NOT EXISTS (SELECT 1 FROM downloaded_media WHERE peer_id=? AND message_id=?)""",
            (item.peer_id, item.message_id, item.peer_id, item.message_id),
        )
        if archived.rowcount:
            self._connection.execute(
                """UPDATE pending_media SET target=?,title=?,kind=?,base=?,comment_only=?
                   WHERE peer_id=? AND message_id=?""",
                (item.target, item.title, item.kind, item.base, int(comment_only), item.peer_id, item.message_id),
            )
        return archived.rowcount

    def enqueue_media(self, items: list[PendingMedia]) -> int:
        with self._lock, self._connection:
            return sum(self._enqueue(item) for item in items)

    def comment_discovery(self, route: str) -> CommentDiscovery:
        with self._lock:
            row = self._connection.execute(
                """SELECT discovered,historical_before,latest,live_upper,live_before,cycle
                   FROM comment_discovery WHERE route=?""", (route,),
            ).fetchone()
            return CommentDiscovery(*row) if row else CommentDiscovery()

    def register_comment_posts(self, route: str, posts: list[int], *,
                               previous: CommentDiscovery, state: CommentDiscovery) -> bool:
        """Atomically register a page and advance only its observed discovery cursor."""
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            if self.comment_discovery(route) != previous:
                return False  # A different scanner committed its page first.
            self._connection.executemany(
                "INSERT OR IGNORE INTO comment_threads(route,post_id) VALUES(?,?)",
                [(route, post) for post in posts],
            )
            self._connection.execute(
                """INSERT INTO comment_discovery(route,discovered,historical_before,latest,live_upper,live_before,cycle)
                   VALUES(?,?,?,?,?,?,?) ON CONFLICT(route) DO UPDATE SET
                   discovered=excluded.discovered,historical_before=excluded.historical_before,
                   latest=excluded.latest,live_upper=excluded.live_upper,live_before=excluded.live_before,
                   cycle=excluded.cycle""",
                (route, state.discovered, state.historical_before, state.latest,
                 state.live_upper, state.live_before, state.cycle),
            )
            return True

    def due_comment_thread(self, route: str, now: float, *,
                           newest: bool = False, revisit: bool = False, old_waiter: bool = False):
        with self._lock:
            if newest and not (revisit or old_waiter):
                # The ascending due index can seek one due group in reverse
                # post order. Direct ORDER BY due, post DESC sorts the whole
                # first group, usually the largest (all untouched threads).
                return self._connection.execute(
                    """SELECT post_id,completed,upper_id,offset_id FROM comment_threads
                       WHERE route=? AND due=(SELECT min(due) FROM comment_threads WHERE route=? AND due<=?)
                       ORDER BY post_id DESC LIMIT 1""",
                    (route, route, now),
                ).fetchone()
            filt = "AND due>0" if revisit else ("AND due=0" if old_waiter else "")
            return self._connection.execute(
                f"""SELECT post_id,completed,upper_id,offset_id FROM comment_threads
                    WHERE route=? AND due<=? {filt} ORDER BY due,post_id LIMIT 1""",
                (route, now),
            ).fetchone()

    def commit_comment_page(self, route: str, post: int, items: list[PendingMedia],
                            *, state: str, completed: int, upper: int, offset: int, due: float) -> int:
        """Advance a single thread only with its durable, routed pending items."""
        with self._lock, self._connection:
            queued = sum(self._enqueue(item, comment_only=True) for item in items)
            self._connection.executemany(
                """INSERT INTO comment_routes(peer_id,message_id,route,post_id)
                   SELECT peer_id,message_id,?,? FROM pending_media
                   WHERE peer_id=? AND message_id=?
                   ON CONFLICT(peer_id,message_id,route) DO UPDATE SET post_id=excluded.post_id""",
                [(route, post, item.peer_id, item.message_id) for item in items],
            )
            self._connection.execute(
                """UPDATE comment_threads SET completed=?,upper_id=?,offset_id=?,due=?
                   WHERE route=? AND post_id=?""",
                (completed, upper, offset, due, state, post),
            )
            return queued

    def comment_parent_post(self, route: str, peer_id: int, message_id: int) -> int | None:
        with self._lock:
            row = self._connection.execute(
                """SELECT post_id FROM comment_routes
                   WHERE route=? AND peer_id=? AND message_id=? AND post_id>0""",
                (route, peer_id, message_id),
            ).fetchone()
            return row[0] if row else None

    def commit_scan_batch(
        self, peer_id: int, items: list[PendingMedia], *,
        completed: int, upper: int, cursor: int, direction: str, media_types: str,
        account_id: str = "default", comment_route: str | None = None,
    ) -> int:
        """Enqueue media and advance the scan cursor in one SQLite transaction.

        If interrupted before commit the slice is replayed; if committed,
        pending downloads survive restarts even though the cursor advanced.
        """
        with self._lock, self._connection:
            queued = sum(self._enqueue(item, comment_only=comment_route is not None) for item in items)
            if comment_route is not None:
                self._connection.executemany(
                    """INSERT OR IGNORE INTO comment_routes(peer_id,message_id,route)
                       SELECT peer_id,message_id,? FROM pending_media
                       WHERE peer_id=? AND message_id=?""",
                    [(comment_route, item.peer_id, item.message_id) for item in items],
                )
            if account_id == "default":
                table = "scan_state"
                columns = "peer_id,completed_id,upper_id,cursor_id,direction,media_types"
                vals = (peer_id, completed, upper, cursor, direction, media_types)
                conflict = "peer_id"
            else:
                table = "account_scan_state"
                columns = "account_id,peer_id,completed_id,upper_id,cursor_id,direction,media_types"
                vals = (account_id, peer_id, completed, upper, cursor, direction, media_types)
                conflict = "account_id,peer_id"
            placeholders = ",".join("?" for _ in vals)
            self._connection.execute(
                f"""INSERT INTO {table}({columns}) VALUES({placeholders})
                    ON CONFLICT({conflict}) DO UPDATE SET
                    completed_id=excluded.completed_id,upper_id=excluded.upper_id,
                    cursor_id=excluded.cursor_id,direction=excluded.direction,
                    media_types=excluded.media_types""", vals,
            )
            return queued

    @contextmanager
    def _before_push_race(self) -> Iterator[None]:
        """Only the candidate query or claim may fail fast, never its cleanup."""
        if not self._lock.acquire(blocking=False):
            raise RealtimeSelectionUnavailable
        try:
            self._connection.execute("PRAGMA busy_timeout = 0")
            try:
                yield
            except sqlite3.OperationalError as exc:
                code = getattr(exc, "sqlite_errorcode", None)
                if code is not None:
                    if code & 0xff not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                        raise
                elif str(exc).partition(":")[0].lower() not in (
                    # Python 3.10 has no sqlite_errorcode.
                    "database is busy", "database is locked",
                    "database table is locked", "database schema is locked",
                ):
                    raise
                raise RealtimeSelectionUnavailable from exc
            finally:
                self._connection.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")
        finally:
            self._lock.release()

    @contextmanager
    def _realtime_transaction(self, guard=None) -> Iterator[None]:
        # This connection is shared with the ordinary worker. Limit how long
        # new push work can block its loop on another SQLite writer; existing
        # ordinary operations retain their established timeout.
        with self._lock:
            timeout = min(self._busy_timeout_ms, _REALTIME_BUSY_TIMEOUT_MS)
            self._connection.execute(f"PRAGMA busy_timeout = {timeout}")
            try:
                with self._connection:
                    self._connection.execute("BEGIN IMMEDIATE")
                    with guard() if guard is not None else nullcontext():
                        yield
                        self._connection.commit()
            finally:
                self._connection.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")

    def realtime_cursor(self, account_id: str, peer_id: int, epoch: str) -> int | None:
        with self._lock:
            row = self._connection.execute(
                """SELECT completed_id FROM realtime_cursor
                   WHERE account_id=? AND peer_id=? AND epoch=?""",
                (account_id, peer_id, epoch),
            ).fetchone()
            return int(row[0]) if row else None

    def previous_realtime_boundary(self, account_id: str, peer_id: int) -> int | None:
        """A conservative takeover watermark from another account's coverage."""
        with self._lock:
            value = self._connection.execute(
                """SELECT MIN(completed_id) FROM realtime_cursor
                   WHERE peer_id=? AND account_id<>?""",
                (peer_id, account_id),
            ).fetchone()[0]
            return int(value) if value is not None else None

    def start_realtime(
        self, account_id: str, peer_id: int, epoch: str, baseline: int, *,
        promote_before: int | None = None, kinds: frozenset[str] = frozenset(),
    ) -> int:
        """Record the tail/scheduled watermark and migrate existing cutover work."""
        with self._realtime_transaction():
            cursor = self.realtime_cursor(account_id, peer_id, epoch)
            if cursor is not None:
                return cursor
            self._connection.execute(
                """INSERT INTO realtime_cursor(account_id,peer_id,epoch,completed_id)
                   VALUES (?,?,?,?) ON CONFLICT(account_id,peer_id) DO UPDATE SET
                   epoch=excluded.epoch,completed_id=excluded.completed_id""",
                (account_id, peer_id, epoch, baseline),
            )
            if promote_before is not None and kinds:
                self._connection.execute(
                    """UPDATE pending_media SET realtime=1
                       WHERE peer_id=? AND message_id<=? AND realtime=0 AND comment_only=0
                       AND NOT (peer_id>0 AND target=('-'||peer_id))
                       AND (kind='' OR instr(','||?||',', ','||kind||',')>0)
                       AND NOT EXISTS (SELECT 1 FROM downloaded_media d
                           WHERE d.peer_id=pending_media.peer_id
                             AND d.message_id=pending_media.message_id)""",
                    (peer_id, promote_before, ",".join(sorted(kinds))),
                )
            return baseline

    def commit_realtime(self, account_id: str, peer_id: int, epoch: str,
                        completed: int, items: list[PendingMedia], *,
                        observed: set[int] | None = None,
                        guard=None, current: Callable[[], bool] | None = None,
                        ) -> tuple[int, int | None]:
        """Atomically enqueue and checkpoint a proven history range or push batch.

        Out-of-order pushes are durable, but cannot move the cursor past a
        missing predecessor. A different epoch cannot write anything, even
        if its asynchronous task is still unwinding.
        """
        with self._realtime_transaction(guard):
            if current is not None and not current():
                return 0, None
            cursor = self.realtime_cursor(account_id, peer_id, epoch)
            if cursor is None or (observed is None and completed <= cursor):
                return 0, cursor
            changed = 0
            for item in items:
                if item.peer_id != peer_id or not 0 < item.message_id <= completed:
                    raise ValueError("Real-time queue item does not match its cursor")
                if item.message_id <= cursor and (observed is None or item.message_id not in observed):
                    continue
                # A concurrent history scan can reach this ID even if its
                # already-buffered push was not visible in that scan. The
                # exact observed push may still enqueue idempotently without
                # moving the cursor backward or changing retry state.
                self._enqueue(item)
                changed += self._connection.execute(
                    """UPDATE pending_media SET realtime=1,
                           kind=?
                       WHERE peer_id=? AND message_id=? AND realtime=0
                         AND NOT (peer_id>0 AND target=('-'||peer_id))""",
                    (item.kind, peer_id, item.message_id),
                ).rowcount
            advance = completed
            if observed is not None:
                advance = cursor
                while advance < completed and advance + 1 in observed:
                    advance += 1
            if advance > cursor:
                self._connection.execute(
                    """UPDATE realtime_cursor SET completed_id=?
                       WHERE account_id=? AND peer_id=? AND epoch=?""",
                    (advance, account_id, peer_id, epoch),
                )
            return changed, advance

    def pending_for_target(self, target: str, limit: int = 16, *,
                           account_id: str | None = None,
                           kinds: set[str] | None = None,
                           realtime: bool | None = None) -> list[PendingMedia]:
        order = "message_id" if realtime is True else "rowid"
        if account_id is None:
            with self._lock:
                return [PendingMedia(*row) for row in self._connection.execute(
                    f"""SELECT peer_id, message_id, target, title, kind, base
                       FROM pending_media WHERE target=? AND comment_only=0 AND (? IS NULL OR realtime=?)
                       ORDER BY {order} LIMIT ?""",
                    (target, realtime, realtime, limit),
                )]
        # An old positive-ID row whose target explicitly uses the marked
        # basic-chat ID belongs to the old Chat namespace, not a Channel.
        # Leave it in the DB for rollback, but do not dispatch it.
        now = time.time()
        if kinds is not None and not kinds:
            return []
        selected = ",".join(sorted(kinds)) if kinds is not None else ""
        with self._lock:
            return [PendingMedia(*row) for row in self._connection.execute(
                f"""SELECT p.peer_id,p.message_id,p.target,p.title,p.kind,p.base
                   FROM pending_media p WHERE p.target=? AND p.comment_only=0
                   AND NOT (p.peer_id>0 AND p.target=('-'||p.peer_id))
                   AND (? IS NULL OR p.realtime=?)
                   AND (?='' OR p.kind='' OR instr(','||?||',', ','||p.kind||',')>0)
                   AND NOT EXISTS (SELECT 1 FROM downloaded_media d
                       WHERE d.peer_id=p.peer_id AND d.message_id=p.message_id)
                   AND NOT EXISTS (SELECT 1 FROM download_claims c
                       WHERE c.peer_id=p.peer_id AND c.message_id=p.message_id
                         AND c.expires_at>?)
                   AND NOT EXISTS (SELECT 1 FROM account_attempt_backoff b
                       WHERE b.account_id=? AND b.peer_id=p.peer_id
                         AND b.message_id=p.message_id AND b.retry_after>?)
                   AND NOT EXISTS (SELECT 1 FROM account_unreadable_media u
                       WHERE u.account_id=? AND u.peer_id=p.peer_id AND u.message_id=p.message_id
                         AND (u.retry_after IS NULL OR u.retry_after>?))
                   {_MEDIA_NOT_READY.format(peer="p.peer_id", message="p.message_id")}
                   {_MONITOR_NOT_HELD.format(peer="p.peer_id", message="p.message_id")}
                   {_SERVER_DEFERRAL_NOT_HELD.format(peer="p.peer_id", message="p.message_id")}
                   ORDER BY p.{order} LIMIT ?""",
                (target, realtime, realtime, selected, selected, now, account_id, now,
                 account_id, now, now, now, account_id, limit),
            )]

    def pending_for_peer(self, peer_id: int, *, account_id: str,
                         limit: int = 16, now: float | None = None,
                         kinds: set[str] | None = None,
                         realtime: bool | None = None,
                         comment_route: str | None = None,
                         before_race: bool = False,
                         defer_retained: tuple[int, ...] = (),
                         rechecks: dict[int, float] | None = None) -> list[PendingMedia]:
        """Claimable files by canonical peer, constrained to this monitor's media."""
        order = "message_id" if realtime is True else "rowid"
        now = time.time() if now is None else now
        selected = ",".join(sorted(kinds)) if kinds is not None else ""
        if kinds is not None and not kinds:
            return []
        route_clause = ("""AND EXISTS (SELECT 1 FROM comment_routes r
                           WHERE r.peer_id=p.peer_id AND r.message_id=p.message_id AND r.route=?)"""
                        if comment_route is not None else "AND p.comment_only=0")
        # Filter before LIMIT, not after a first page of waiting pushes.
        # Prior unreadable rows and timeout/alternate attempts never use
        # retained hints and must remain available to the ordinary lookup.
        wait_clause = ""
        wait_params = ()
        if realtime and defer_retained:
            wait_clause = f"""AND (p.message_id NOT IN ({",".join("?" for _ in defer_retained)})
                    OR EXISTS (SELECT 1 FROM account_unreadable_media u
                        WHERE u.account_id=? AND u.peer_id=p.peer_id AND u.message_id=p.message_id)
                    OR EXISTS (SELECT 1 FROM media_timeout_retry r
                        WHERE r.peer_id=p.peer_id AND r.message_id=p.message_id))"""
            wait_params = (*defer_retained, account_id)
        unreadable = """AND NOT EXISTS (SELECT 1 FROM account_unreadable_media u
                       WHERE u.account_id=? AND u.peer_id=p.peer_id AND u.message_id=p.message_id
                         AND (u.retry_after IS NULL OR u.retry_after>?))"""
        params = (account_id, now)
        if rechecks is not None:
            if not rechecks or not realtime or comment_route is not None:
                return []
            # A separate, bounded pass for otherwise hidden jobs. No
            # ordinary work, expired deadlines or timeout alternates.
            wait_clause += f""" AND p.message_id IN ({",".join("?" for _ in rechecks)})"""
            wait_params += tuple(rechecks)
            pairs = ",".join("(?,?)" for _ in rechecks)
            unreadable = f"""AND EXISTS (SELECT 1 FROM account_unreadable_media u
                   WHERE u.account_id=? AND u.peer_id=p.peer_id AND u.message_id=p.message_id
                     AND u.misses=1 AND u.retry_after>?
                     AND (u.message_id,u.retry_after) IN (VALUES {pairs}))
                   AND NOT EXISTS (SELECT 1 FROM media_timeout_retry r
                       WHERE r.peer_id=p.peer_id AND r.message_id=p.message_id)"""
            params += tuple(v for pair in rechecks.items() for v in pair)
        with self._before_push_race() if before_race else self._lock:
            return [PushRecheck(*row, rechecks[row[1]]) if rechecks else PendingMedia(*row)
                    for row in self._connection.execute(
                f"""SELECT p.peer_id,p.message_id,p.target,p.title,p.kind,p.base
                   FROM pending_media p WHERE p.peer_id=? {route_clause} {wait_clause}
                   AND NOT (p.peer_id>0 AND p.target=('-'||p.peer_id))
                   AND (? IS NULL OR p.realtime=?)
                   AND (?='' OR p.kind='' OR instr(','||?||',', ','||p.kind||',')>0)
                   AND NOT EXISTS (SELECT 1 FROM downloaded_media d
                       WHERE d.peer_id=p.peer_id AND d.message_id=p.message_id)
                   AND NOT EXISTS (SELECT 1 FROM download_claims c
                       WHERE c.peer_id=p.peer_id AND c.message_id=p.message_id
                         AND c.expires_at>?)
                   AND NOT EXISTS (SELECT 1 FROM account_attempt_backoff b
                       WHERE b.account_id=? AND b.peer_id=p.peer_id
                         AND b.message_id=p.message_id AND b.retry_after>?)
                   {unreadable}
                   {_MEDIA_NOT_READY.format(peer="p.peer_id", message="p.message_id")}
                   {_MONITOR_NOT_HELD.format(peer="p.peer_id", message="p.message_id")}
                   {_SERVER_DEFERRAL_NOT_HELD.format(peer="p.peer_id", message="p.message_id")}
                   ORDER BY p.{order} LIMIT ?""",
                (peer_id, *((comment_route,) if comment_route is not None else ()), *wait_params,
                 realtime, realtime, selected, selected, now, account_id, now,
                 *params, now, now, account_id, limit),
            )]

    def try_claim(self, account_id: str, peer_id: int, message_id: int, *,
                  ttl: float = 600, now: float | None = None,
                  manual_link: bool = False, before_race: bool = False,
                  recheck_after: float | None = None) -> str | None:
        """Return a unique token for this acquisition, not merely for this account."""
        if not 0 < ttl < float("inf"):
            raise ValueError("Lease TTL must be finite and positive")
        token = uuid.uuid4().hex
        with self._before_push_race() if before_race else self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            # Keep the real cooldown throughout. A crash, stale selection
            # or cancelled claim must not unlock ordinary retries.
            if recheck_after is not None and (
                manual_link or not self._recheck_matches(
                    self._connection, account_id, peer_id, message_id, recheck_after, now,
                )
            ):
                return None
            result = self._connection.execute(
                f"""INSERT INTO download_claims(peer_id,message_id,account_id,expires_at,claim_token)
                   SELECT ?,?,?,?,? WHERE
                     (? OR EXISTS (SELECT 1 FROM pending_media WHERE peer_id=? AND message_id=?
                             AND NOT (peer_id>0 AND target=('-'||peer_id))))
                     AND NOT EXISTS (SELECT 1 FROM media_timeout_retry WHERE ?
                             AND peer_id=? AND message_id=? AND (retry_after IS NULL OR retry_after>?))
                     AND NOT EXISTS (SELECT 1 FROM downloaded_media
                                     WHERE peer_id=? AND message_id=?)
                     AND NOT EXISTS (SELECT 1 FROM account_attempt_backoff
                                     WHERE account_id=? AND peer_id=? AND message_id=?
                                       AND retry_after>?)
                     AND NOT EXISTS (SELECT 1 FROM account_unreadable_media
                                     WHERE account_id=? AND peer_id=? AND message_id=?
                                       AND (retry_after IS NULL OR retry_after>?))
                     {_MEDIA_NOT_READY.format(peer="?", message="?")}
                     {_MONITOR_NOT_HELD.format(peer="?", message="?")}
                     AND (? OR NOT EXISTS (SELECT 1 FROM media_server_deferrals s
                           WHERE s.peer_id=? AND s.message_id=? AND s.stopped=1))
                   ON CONFLICT(peer_id,message_id) DO UPDATE SET
                     account_id=excluded.account_id,expires_at=excluded.expires_at,
                     claim_token=excluded.claim_token,transfer_started=0
                   WHERE download_claims.expires_at<=?""",
                (peer_id, message_id, account_id, now + ttl, token,
                 manual_link, peer_id, message_id, manual_link, peer_id, message_id, now,
                 peer_id, message_id,
                 account_id, peer_id, message_id, now,
                 account_id, peer_id, message_id, now if recheck_after is None else recheck_after,
                 peer_id, message_id, now, now, account_id,
                 peer_id, message_id, manual_link, peer_id, message_id, now),
            )
            return token if result.rowcount == 1 else None

    def renew_claim(self, account_id: str, peer_id: int, message_id: int, *,
                    token: str, ttl: float = 600, now: float | None = None) -> bool:
        if not 0 < ttl < float("inf"):
            raise ValueError("Lease TTL must be finite and positive")
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            result = self._connection.execute(
                """UPDATE download_claims SET expires_at=?
                   WHERE peer_id=? AND message_id=? AND account_id=?
                     AND claim_token=? AND expires_at>?""",
                (now + ttl, peer_id, message_id, account_id, token, now),
            )
            return result.rowcount == 1

    def _release_claim_locked(self, account_id: str, peer_id: int, message_id: int,
                              token: str, now: float) -> bool:
        return self._connection.execute(
            """DELETE FROM download_claims
               WHERE peer_id=? AND message_id=? AND account_id=?
                 AND claim_token=? AND expires_at>?""",
            (peer_id, message_id, account_id, token, now),
        ).rowcount == 1

    def release_claim(self, account_id: str, peer_id: int, message_id: int, *,
                      token: str, cooldown: float = 0, now: float | None = None) -> bool:
        """Only a live attempt can clear its lease and set its account's backoff."""
        with self._lock, self._connection:
            check_time = time.time() if now is None else now
            if not self._owns_claim_locked(account_id, peer_id, message_id, token, check_time):
                # A successful publication consumes this exact token. Do not
                # wait behind another writer just to perform a no-op cleanup.
                return False
            # Still fence the write: another connection can consume or
            # replace the token after the read-only preflight.
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            owned = self._release_claim_locked(account_id, peer_id, message_id, token, now)
            if owned:
                self._set_attempt_backoff_locked(account_id, peer_id, message_id, cooldown, now)
            return owned

    def finish_server_deferral(self, account_id: str, peer: int, mid: int, *,
                               token: str, cooldown: float, downloaded: int, variant: str | None,
                               now: float | None = None) -> ServerDeferral | None:
        """Release one whole-file attempt and record its service wait atomically.

        A typed rate limit is not a bad file. Retain the existing account
        deadline, but stop handing out this task after repeated no-progress
        waits. Do not fence an already-admitted realtime publication.
        """
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            attempt = self._connection.execute(
                """SELECT transfer_started FROM download_claims
                   WHERE peer_id=? AND message_id=? AND claim_token=?""", (peer, mid, token),
            ).fetchone()
            if not self._release_claim_locked(account_id, peer, mid, token, now):
                return None
            self._set_attempt_backoff_locked(account_id, peer, mid, cooldown, now)
            key = peer, mid
            # A tdln deadline from a previous invocation can postpone this
            # claim before any new media request. Do not count the old wait again.
            if not attempt or not attempt[0]:
                return None
            if not self._connection.execute(
                "SELECT 1 FROM pending_media WHERE peer_id=? AND message_id=?", key,
            ).fetchone() or self.contains(*key):
                return None
            previous = self._connection.execute(
                """SELECT streak,high_water,variant FROM media_server_deferrals
                   WHERE peer_id=? AND message_id=?""", key,
            ).fetchone()
            streak, high_water, previous_variant = previous or (0, 0, None)
            if variant is not None and previous_variant is not None and variant != previous_variant:
                # An edited post can carry a different file at the same message ID.
                streak, high_water = 0, 0
            if downloaded > high_water:
                streak, high_water = 0, downloaded
            else:
                streak = min(streak + 1, _SERVER_DEFERRAL_LIMIT)
            stopped = streak >= _SERVER_DEFERRAL_LIMIT
            self._connection.execute(
                """INSERT INTO media_server_deferrals VALUES(?,?,?,?,?,?)
                   ON CONFLICT(peer_id,message_id) DO UPDATE SET
                       streak=excluded.streak,high_water=excluded.high_water,
                       variant=excluded.variant,stopped=excluded.stopped""",
                (*key, streak, high_water, variant or previous_variant, stopped),
            )
            return ServerDeferral(streak, stopped)

    def server_deferral_stops(self, keys: Iterable[tuple[int, int]]) -> set[tuple[int, int]]:
        with self._lock:
            return {key for key in keys if self._server_deferral_stopped(self._connection, *key)}

    @staticmethod
    def _server_deferral_stopped(db, peer, mid) -> bool:
        return db.execute(
            "SELECT 1 FROM media_server_deferrals WHERE peer_id=? AND message_id=? AND stopped=1",
            (peer, mid),
        ).fetchone() is not None

    def _set_attempt_backoff_locked(self, account_id: str, peer_id: int, message_id: int,
                                   cooldown: float, now: float) -> None:
        if cooldown > 0:
            self._connection.execute(
                """INSERT INTO account_attempt_backoff(account_id,peer_id,message_id,retry_after)
                   VALUES (?,?,?,?) ON CONFLICT(account_id,peer_id,message_id)
                   DO UPDATE SET retry_after=MAX(account_attempt_backoff.retry_after, excluded.retry_after)""",
                (account_id, peer_id, message_id, now + cooldown),
            )

    def defer_realtime_push(self, account_id: str, peer_id: int, message_id: int,
                            cooldown: float, *, hold_revision: int | None = None) -> None:
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            if not self.contains(peer_id, message_id) and (
                hold_revision is None or self._monitor_file_current_locked(peer_id, message_id, hold_revision)
            ):
                self._set_attempt_backoff_locked(account_id, peer_id, message_id, cooldown, time.time())

    def is_media_alternate(self, peer_id: int, message_id: int, *, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        with self._lock:
            return self._connection.execute(
                """SELECT 1 FROM media_timeout_retry WHERE peer_id=? AND message_id=?
                   AND retry_after>?""", (peer_id, message_id, now),
            ).fetchone() is not None

    def is_realtime_media(self, peer_id: int, message_id: int) -> bool:
        with self._lock:
            return self._connection.execute(
                "SELECT 1 FROM pending_media WHERE peer_id=? AND message_id=? AND realtime=1",
                (peer_id, message_id),
            ).fetchone() is not None

    def begin_media_transfer(self, account_id: str, peer_id: int, message_id: int, *,
                             token: str, now: float | None = None,
                             current: Callable[[], bool] | None = None) -> bool:
        """A lease becomes a transfer only after the worker has eligible metadata."""
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if current is not None:
                # The aged hint may not acquire alternate retry rights, even
                # if one became available while this file was being staged.
                # This branch only sets the normal transfer-start marker.
                if (not current()
                        or self._retained_claim_state(
                            self._connection, account_id, peer_id, message_id, token,
                        ) is not True
                        or not current()):
                    return False
            else:
                if not self._owns_claim_locked(account_id, peer_id, message_id, token, now):
                    return False
                # A push can time out while this worker is resolving the channel or
                # reading the message. Recheck the live policy at the transfer boundary.
                row = self._connection.execute(
                    """SELECT retry_after,fallback_until,fallback_from,fallback_token
                       FROM media_timeout_retry WHERE peer_id=? AND message_id=?""",
                    (peer_id, message_id),
                ).fetchone()
                if row is not None:
                    retry_after, until, origin, spent = row
                    if retry_after is None:
                        return False
                    if retry_after > now and spent != token:
                        if spent is not None or until <= now or origin == account_id:
                            return False
                        self._connection.execute(
                            "UPDATE media_timeout_retry SET fallback_token=? WHERE peer_id=? AND message_id=?",
                            (token, peer_id, message_id),
                        )
            self._connection.execute(
                "UPDATE download_claims SET transfer_started=1 WHERE peer_id=? AND message_id=?",
                (peer_id, message_id),
            )
            return True

    def finish_media_timeout(self, account_id: str, peer_id: int, message_id: int, *,
                             token: str, cooldown: float = 0, downloaded: int = 0,
                             variant: str | None = None, now: float | None = None) -> MediaRetry | None:
        """Count the timeout and retain this account's server wait in one transaction."""
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if not self._release_claim_locked(account_id, peer_id, message_id, token, now):
                return None
            self._set_attempt_backoff_locked(account_id, peer_id, message_id, cooldown, now)
            if downloaded > 0 and self._connection.execute(
                "SELECT 1 FROM pending_media WHERE peer_id=? AND message_id=?", (peer_id, message_id),
            ).fetchone():
                self._connection.execute(
                    """INSERT INTO media_server_deferrals VALUES(?,?,0,?,?,0)
                       ON CONFLICT(peer_id,message_id) DO UPDATE SET
                           high_water=CASE
                               WHEN excluded.variant<>media_server_deferrals.variant THEN excluded.high_water
                               ELSE MAX(media_server_deferrals.high_water,excluded.high_water)
                           END,
                           variant=COALESCE(excluded.variant, media_server_deferrals.variant)
                       WHERE media_server_deferrals.stopped=0""",
                    (peer_id, message_id, downloaded, variant),
                )
            return self._record_media_timeout_locked(account_id, peer_id, message_id, now, token=token)

    def _record_media_timeout_locked(self, account: str, peer: int, mid: int, now: float,
                                     *, token: str | None = None,
                                     concurrent: str | None = None) -> MediaRetry:
        # A proven non-rate transfer failure breaks the consecutive wait
        # sequence. It never clears an established stop or its high water.
        self._connection.execute(
            """UPDATE media_server_deferrals SET streak=0
               WHERE peer_id=? AND message_id=? AND stopped=0""", (peer, mid),
        )
        previous = self._connection.execute(
            "SELECT rounds,fallback_token FROM media_timeout_retry WHERE peer_id=? AND message_id=?",
            (peer, mid),
        ).fetchone()
        if previous is not None and token is not None and previous[1] == token:
            rounds = previous[0]  # A concurrent attempt is still the same round.
        else:
            rounds = min((previous[0] if previous else 0) + 1, len(_MEDIA_RETRY_SECONDS) + 1)
        delay = _MEDIA_RETRY_SECONDS[rounds - 1] if rounds <= len(_MEDIA_RETRY_SECONDS) else None
        alternate = previous is None and peer > 0 and concurrent is None
        self._connection.execute(
            """INSERT INTO media_timeout_retry
               (peer_id,message_id,rounds,retry_after,fallback_until,fallback_from,fallback_token)
               VALUES (?,?,?,?,?,?,?) ON CONFLICT(peer_id,message_id) DO UPDATE SET
               rounds=excluded.rounds,retry_after=excluded.retry_after,
               fallback_until=excluded.fallback_until,fallback_from=excluded.fallback_from,
               fallback_token=excluded.fallback_token""",
            (peer, mid, rounds, None if delay is None else now + delay,
             now + _MEDIA_ALTERNATE_SECONDS if alternate else 0, account if alternate else "",
             concurrent),
        )
        return MediaRetry(rounds, delay, alternate)

    def record_realtime_failure(self, account: str, peer: int, mid: int, *,
                                epoch: str, started: float, missing: bool = False,
                                cooldown: float = 0, hold_revision: int | None = None,
                                ) -> MediaRetry | UnreadableRetry | None:
        """Record an observed push failure without taking another worker's claim."""
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            if (not self._monitor_file_current_locked(peer, mid, hold_revision)
                    or self.realtime_cursor(account, peer, epoch) is None or self.contains(peer, mid)):
                return None
            if not self._connection.execute(
                "SELECT 1 FROM pending_media WHERE peer_id=? AND message_id=? AND realtime=1", (peer, mid),
            ).fetchone():
                return None
            now = time.time()
            self._set_attempt_backoff_locked(account, peer, mid, cooldown, now)
            if missing:
                if self._connection.execute(
                    """SELECT 1 FROM account_unreadable_media
                       WHERE account_id=? AND peer_id=? AND message_id=?
                         AND (retry_after IS NULL OR retry_after>?)""",
                    (account, peer, mid, started),
                ).fetchone():
                    return None
                return self._record_unreadable_locked(account, peer, mid, now)
            same_round = self._connection.execute(
                """SELECT retry_after FROM media_timeout_retry WHERE peer_id=? AND message_id=?
                   AND (retry_after IS NULL OR retry_after>?)""",
                (peer, mid, started),
            ).fetchone()
            if same_round is not None:
                # This account already tried in this round. Keep the alternate
                # opportunity available to a different, untried account.
                if same_round[0] is not None:
                    self._set_attempt_backoff_locked(account, peer, mid, same_round[0] - now, now)
                return None
            concurrent = self._connection.execute(
                """SELECT claim_token FROM download_claims WHERE peer_id=? AND message_id=?
                   AND expires_at>? AND transfer_started=1""", (peer, mid, now),
            ).fetchone()
            return self._record_media_timeout_locked(
                account, peer, mid, now, concurrent=concurrent[0] if concurrent else None,
            )

    @staticmethod
    def _monitor_file_control(db, peer: int, mid: int) -> tuple[str | None, int]:
        row = db.execute(
            "SELECT reason,revision FROM monitor_file_controls WHERE peer_id=? AND message_id=?",
            (peer, mid),
        ).fetchone()
        return (row[0], row[1]) if row else (None, 0)

    def _monitor_file_current_locked(self, peer: int, mid: int, revision: int | None = None) -> bool:
        reason, actual = self._monitor_file_control(self._connection, peer, mid)
        return reason is None and (revision is None or revision == actual)

    def monitor_file_hold(self, peer: int, mid: int) -> str | None:
        with self._lock:
            return self._monitor_file_control(self._connection, peer, mid)[0]

    def monitor_file_holds(
        self, keys: Iterable[tuple[int, int]] | None = None,
    ) -> dict[tuple[int, int], str]:
        with self._lock:
            if keys is None:
                return {(peer, mid): reason for peer, mid, reason in self._connection.execute(
                    "SELECT peer_id,message_id,reason FROM monitor_file_controls WHERE reason IS NOT NULL",
                )}
            result = {}
            for peer, mid in set(keys):
                reason, _ = self._monitor_file_control(self._connection, peer, mid)
                if reason is not None:
                    result[peer, mid] = reason
            return result

    def hold_monitor_file(self, peer: int, mid: int, reason: str = "cancelled", *,
                          allow_unqueued: bool = False, unqueued_job: PendingMedia | None = None) -> str:
        """Persist a cross-account hold before revoking this key's monitored lease.

        An active fresh push can be held before its queue row is committed.
        Only callers that already own such a registered task use allow_unqueued.
        Supply its actual pending metadata so it remains visible after restart
        without advancing a realtime cursor past unscanned posts.
        """
        if reason not in _MONITOR_HOLD_REASONS:
            raise ValueError(f"Unknown monitor hold reason: {reason}")
        key = peer, mid
        if unqueued_job is not None and (
            not allow_unqueued or key != (unqueued_job.peer_id, unqueued_job.message_id)
            or (peer > 0 and unqueued_job.target == f"-{peer}")
        ):
            raise ValueError("Fresh push metadata does not match the monitor hold")
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            if self.contains(*key):
                return "finished"
            if self._publication_intent_locked(*key) is not None:
                # A final-path operation might already have been dispatched.
                return "publishing"
            prior, _ = self._monitor_file_control(self._connection, *key)
            if self._connection.execute(
                """SELECT 1 FROM pending_media WHERE peer_id=? AND message_id=?
                   AND NOT (peer_id>0 AND target=('-'||peer_id))""", key,
            ).fetchone() is None:
                if prior is None and not allow_unqueued:
                    return "not_pending"
                if unqueued_job is not None:
                    self._enqueue(unqueued_job)
                    self._connection.execute(
                        "UPDATE pending_media SET realtime=1 WHERE peer_id=? AND message_id=?", key,
                    )
            if prior == "cancelled":
                return prior
            if prior != reason:
                self._connection.execute(
                    """INSERT INTO monitor_file_controls VALUES (?,?,?,1)
                       ON CONFLICT(peer_id,message_id) DO UPDATE
                       SET reason=excluded.reason,revision=monitor_file_controls.revision+1""", (*key, reason),
                )
            self._connection.execute("DELETE FROM download_claims WHERE peer_id=? AND message_id=?", key)
            return reason

    def skip_monitor_file(self, peer: int, mid: int) -> str:
        """Compatibility with the stop-auto-retry button's ledger contract."""
        result = self.hold_monitor_file(peer, mid, "cancelled")
        return "skipped" if result == "cancelled" else result

    def _resume_monitor_file_locked(self, peer: int, mid: int, reason: str | None) -> bool:
        return self._connection.execute(
            """UPDATE monitor_file_controls SET reason=NULL
               WHERE peer_id=? AND message_id=? AND reason IS NOT NULL AND (? IS NULL OR reason=?)""",
            (peer, mid, reason, reason),
        ).rowcount == 1

    def resume_monitor_file(self, peer: int, mid: int, *, reason: str | None = None) -> bool:
        """Clear only the specified manual hold, never a server or retry wait."""
        if reason is not None and reason not in _MONITOR_HOLD_REASONS:
            raise ValueError(f"Unknown monitor hold reason: {reason}")
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            return self._resume_monitor_file_locked(peer, mid, reason)

    def stopped_media_downloads(self, limit: int = 200) -> list[PendingMedia]:
        with self._lock:
            return [PendingMedia(*row) for row in self._connection.execute(
                """SELECT p.peer_id,p.message_id,p.target,p.title,p.kind,p.base
                   FROM pending_media p
                   WHERE EXISTS (SELECT 1 FROM monitor_file_controls h
                       WHERE h.peer_id=p.peer_id AND h.message_id=p.message_id AND h.reason IS NOT NULL)
                   OR EXISTS (SELECT 1 FROM media_timeout_retry r
                       WHERE r.peer_id=p.peer_id AND r.message_id=p.message_id AND r.retry_after IS NULL)
                   OR EXISTS (SELECT 1 FROM media_server_deferrals s
                       WHERE s.peer_id=p.peer_id AND s.message_id=p.message_id AND s.stopped=1)
                   ORDER BY p.rowid DESC LIMIT ?""", (limit,),
            )]

    def retry_stopped_media(self, peer_id: int, message_id: int, *, now: float | None = None) -> bool:
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if self._has_live_claim_locked(peer_id, message_id, now):
                return False
            resumed = self._resume_monitor_file_locked(peer_id, message_id, None)
            server_deferred = self._connection.execute(
                "DELETE FROM media_server_deferrals WHERE peer_id=? AND message_id=? AND stopped=1",
                (peer_id, message_id),
            ).rowcount == 1
            timeout_stopped = self._connection.execute(
                """DELETE FROM media_timeout_retry WHERE peer_id=? AND message_id=?
                   AND retry_after IS NULL""", (peer_id, message_id),
            ).rowcount == 1
            return resumed or server_deferred or timeout_stopped

    @staticmethod
    def _recheck_matches(db, account, peer, mid, deadline, now):
        return (now < deadline <= now + _UNREADABLE_RETRY_SECONDS[0] - PUSH_RECHECK_SECONDS
                and db.execute(
                    """SELECT 1 FROM account_unreadable_media u JOIN pending_media p
                       USING (peer_id,message_id)
                       WHERE u.account_id=? AND u.peer_id=? AND u.message_id=?
                         AND u.misses=1 AND u.retry_after=? AND p.realtime=1 AND p.comment_only=0
                         AND NOT EXISTS (SELECT 1 FROM media_timeout_retry r
                             WHERE r.peer_id=p.peer_id AND r.message_id=p.message_id)""",
                    (account, peer, mid, deadline),
                ).fetchone() is not None)

    def finish_unreadable_claim(self, account_id: str, peer_id: int, message_id: int, *,
                                token: str, now: float | None = None,
                                offer_recheck: Callable[[float], bool] | None = None,
                                recheck_after: float | None = None) -> UnreadableRetry | None:
        """Count a definitive metadata miss and release only this live attempt.

        An omitted retry time on the fourth miss means this account no longer
        claims the shared job. No queue row is deleted.
        """
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if offer_recheck and not self._retained_claim_state(
                self._connection, account_id, peer_id, message_id, token,
            ):
                offer_recheck = None  # Prior miss, timeout retry, hold, or stale lease.
            if not self._release_claim_locked(account_id, peer_id, message_id, token, now):
                return None
            if recheck_after is not None:
                # The early read is not another failed rung. Restart the
                # normal first hour only for the exact row we claimed.
                delay = _UNREADABLE_RETRY_SECONDS[0]
                changed = self._connection.execute(
                    """UPDATE account_unreadable_media SET retry_after=?
                       WHERE account_id=? AND peer_id=? AND message_id=?
                         AND misses=1 AND retry_after=?""",
                    (now + delay, account_id, peer_id, message_id, recheck_after),
                ).rowcount
                return UnreadableRetry(1, delay) if changed else None
            retry = self._record_unreadable_locked(account_id, peer_id, message_id, now)
        # Only the verified live account can opt in, after COMMIT. Other
        # processes and older versions always see the ordinary first hour.
        if offer_recheck and retry.misses == 1 and offer_recheck(now + _UNREADABLE_RETRY_SECONDS[0]):
            return UnreadableRetry(0, PUSH_RECHECK_SECONDS)
        return retry

    def _record_unreadable_locked(self, account: str, peer: int, mid: int, now: float) -> UnreadableRetry:
        key = (account, peer, mid)
        previous = self._connection.execute(
            """SELECT misses FROM account_unreadable_media
               WHERE account_id=? AND peer_id=? AND message_id=?""",
            key,
        ).fetchone()
        misses = min(_UNREADABLE_LIMIT, (previous[0] if previous else 0) + 1)
        delay = _UNREADABLE_RETRY_SECONDS[misses - 1] if misses < _UNREADABLE_LIMIT else None
        self._connection.execute(
            """INSERT INTO account_unreadable_media(account_id,peer_id,message_id,misses,retry_after)
               VALUES (?,?,?,?,?) ON CONFLICT(account_id,peer_id,message_id)
               DO UPDATE SET misses=excluded.misses,retry_after=excluded.retry_after""",
            (*key, misses, now + delay if delay is not None else None),
        )
        return UnreadableRetry(misses, delay)

    def record_readable_message(self, account_id: str, peer_id: int, message_id: int, *,
                                token: str, now: float | None = None) -> bool:
        """Reset a prior unreadable streak on a confirmed, dated Telegram read."""
        key = (account_id, peer_id, message_id)
        with self._lock:
            # No write lock needed for ordinary reads without a miss.
            if self._connection.execute(
                """SELECT 1 FROM account_unreadable_media
                   WHERE account_id=? AND peer_id=? AND message_id=?""",
                key,
            ).fetchone() is None:
                return False
            with self._connection:
                self._connection.execute("BEGIN IMMEDIATE")
                now = time.time() if now is None else now
                if not self._owns_claim_locked(account_id, peer_id, message_id, token, now):
                    return False
                return self._connection.execute(
                    """DELETE FROM account_unreadable_media
                       WHERE account_id=? AND peer_id=? AND message_id=?""",
                    key,
                ).rowcount == 1

    def _owns_claim_locked(self, account_id: str, peer_id: int, message_id: int,
                           token: str, now: float) -> bool:
        return self._connection.execute(
            """SELECT 1 FROM download_claims
               WHERE peer_id=? AND message_id=? AND account_id=?
                 AND claim_token=? AND expires_at>?""",
            (peer_id, message_id, account_id, token, now),
        ).fetchone() is not None

    def owns_claim(self, account_id: str, peer_id: int, message_id: int, *,
                   token: str, now: float | None = None) -> bool:
        """Best-effort preflight; final publication always rechecks under a write lock."""
        with self._lock:
            return self._owns_claim_locked(
                account_id, peer_id, message_id, token, time.time() if now is None else now,
            )

    def _has_live_claim_locked(self, peer_id: int, message_id: int, now: float) -> bool:
        return self._connection.execute(
            """SELECT 1 FROM download_claims
               WHERE peer_id=? AND message_id=? AND expires_at>?""",
            (peer_id, message_id, now),
        ).fetchone() is not None

    def has_live_claim(self, peer_id: int, message_id: int) -> bool:
        with self._lock:
            return self._has_live_claim_locked(peer_id, message_id, time.time())

    def active_claims(self) -> list[tuple[int, int, str, float]]:
        with self._lock:
            return [(int(peer), int(mid), str(owner), float(until))
                    for peer, mid, owner, until in self._connection.execute(
                        "SELECT peer_id,message_id,account_id,expires_at FROM download_claims"
                    )]

    def pending_count(self, target: str | None = None) -> int:
        with self._lock:
            if target is None:
                row = self._connection.execute("SELECT COUNT(*) FROM pending_media").fetchone()
            else:
                row = self._connection.execute(
                    "SELECT COUNT(*) FROM pending_media WHERE target=?", (target,),
                ).fetchone()
            return int(row[0])

    def discard_filtered_claim(self, account: str, peer: int, mid: int, *, token: str) -> bool:
        """Retire pending work only for the caller's live claim; do not record a download.

        All desktop routes share the global filter. Routes for this same physical
        message disappear with the pending row; a later explicit link can reclaim it.
        Existing account cooldowns, saved files and publication intents are untouched.
        """
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            if not self._release_claim_locked(account, peer, mid, token, time.time()):
                return False
            self._connection.execute("DELETE FROM pending_media WHERE peer_id=? AND message_id=?", (peer, mid))
            self._connection.execute("DELETE FROM scan_failures WHERE peer_id=? AND message_id=?", (peer, mid))
            return True

    def remove_pending(self, peer_id: int, message_id: int, *,
                       now: float | None = None) -> None:
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if (not self._has_live_claim_locked(peer_id, message_id, now)
                    and self._monitor_file_current_locked(peer_id, message_id)
                    and not self._server_deferral_stopped(self._connection, peer_id, message_id)):
                self._connection.execute(
                    "DELETE FROM pending_media WHERE peer_id=? AND message_id=?",
                    (peer_id, message_id),
                )

    def mark_failure(self, peer_id: int, message_id: int, *,
                     now: float | None = None) -> None:
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if (self._has_live_claim_locked(peer_id, message_id, now) or self.contains(peer_id, message_id)
                    or not self._monitor_file_current_locked(peer_id, message_id)
                    or self._server_deferral_stopped(self._connection, peer_id, message_id)):
                return
            self._connection.execute(
                "INSERT OR IGNORE INTO scan_failures(peer_id, message_id) VALUES (?, ?)",
                (peer_id, message_id),
            )
            self._connection.execute(
                "DELETE FROM pending_media WHERE peer_id=? AND message_id=?",
                (peer_id, message_id),
            )

    def clear_failure(self, peer_id: int, message_id: int, *,
                      now: float | None = None) -> None:
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if not self._has_live_claim_locked(peer_id, message_id, now):
                self._connection.execute(
                    "DELETE FROM scan_failures WHERE peer_id=? AND message_id=?", (peer_id, message_id),
                )

    def failures(self, peer_id: int, limit: int = 100) -> list[int]:
        with self._lock:
            return [int(row[0]) for row in self._connection.execute(
                "SELECT message_id FROM scan_failures WHERE peer_id=? ORDER BY message_id LIMIT ?",
                (peer_id, limit),
            )]

    def contains(self, peer_id: int, message_id: int) -> bool:
        with self._lock:
            return self._connection.execute(
                "SELECT 1 FROM downloaded_media WHERE peer_id=? AND message_id=?",
                (peer_id, message_id),
            ).fetchone() is not None

    def _record_saved_locked(
        self, peer_id: int, message_id: int, kind: str, path: Path,
        account_id: str | None,
    ) -> None:
        self._connection.execute(
            """INSERT OR IGNORE INTO downloaded_media
               (peer_id, message_id, kind, original_path, saved_at, account_id)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (peer_id, message_id, kind, str(path),
             datetime.now(timezone.utc).isoformat(), account_id),
        )
        # An explicit manual download can satisfy this job. Preserve the
        # generation fence for any old monitored push still unwinding.
        self._resume_monitor_file_locked(peer_id, message_id, None)
        for table in ("scan_failures", "pending_media", "account_attempt_backoff", "account_unreadable_media",
                      "media_timeout_retry"):
            self._connection.execute(
                f"DELETE FROM {table} WHERE peer_id=? AND message_id=?", (peer_id, message_id),
            )

    def mark_saved(self, peer_id: int, message_id: int, kind: str, path: Path, *,
                   now: float | None = None) -> bool:
        """Record manual success only when there is no live monitor lease."""
        with self._lock, self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            now = time.time() if now is None else now
            if self._has_live_claim_locked(peer_id, message_id, now):
                return False
            self._record_saved_locked(peer_id, message_id, kind, path, None)
            self._connection.execute(
                "DELETE FROM download_claims WHERE peer_id=? AND message_id=? AND expires_at<=?",
                (peer_id, message_id, now),
            )
            return True

    @staticmethod
    def _file_identity(path: Path, *, use_digest: bool = False) -> str | None:
        try:
            st = path.lstat()
        except FileNotFoundError:
            return None
        if (not stat.S_ISREG(st.st_mode) or st.st_size <= 0 or
                getattr(st, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            return None
        if st.st_ino and not use_digest:
            return f"{st.st_dev}:{st.st_ino}:{st.st_size}:{st.st_mtime_ns}"
        # Some Windows/network volumes supply no stable file ID. Do not
        # downgrade recovery to "same filename/size", or reject all downloads.
        # This exceptional streaming read is always outside the SQLite writer.
        digest = hashlib.sha256()
        read = 0
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
                read += len(chunk)
        if read != st.st_size or path.lstat().st_mtime_ns != st.st_mtime_ns:
            return None
        return f"sha256:{read}:{digest.hexdigest()}"

    def _completion_accounting_current_locked(self) -> bool:
        if self._completion_accounting:
            if accounting_process_available():
                self._completion_schema_cookie = accounting_schema_current(
                    self._connection, self._completion_schema_cookie)
                self._completion_accounting = self._completion_schema_cookie is not None
            else:
                self._completion_accounting = False
        return self._completion_accounting

    def _track_completion_veto_locked(self, token, peer, mid):
        # Keep only exact UUIDs this handle is actually working with. The
        # per-process bounded set covers recovery in another History handle.
        if accounting_process_available() and publication_vetoed(token):
            self._completion_veto = {old: key for old, key in self._completion_veto.items()
                                     if publication_vetoed(old)}
            if token not in self._completion_veto and len(self._completion_veto) >= 64:
                self._completion_accounting = False
                self._completion_veto.clear()
            else:
                self._completion_veto[token] = (peer, mid)

    def _veto_completion_locked(self, token, peer, mid):
        # Register BEFORE the two independent SQLite writes. Another handle
        # in this process must not resurrect a rejected token if both fail.
        remember_publication_veto(token)
        if not accounting_process_available():
            self._completion_accounting = False
            self._completion_veto.clear()
        else:
            self._track_completion_veto_locked(token, peer, mid)

    @contextmanager
    def _completion_veto_after_commit(self, peer, mid):
        yield  # No cleanup if the actual SQLite transaction raises or rolls back.
        if not self._completion_veto:
            return
        with self._lock:
            tokens = [token for token, key in self._completion_veto.items() if key == (peer, mid)]
            if tokens:
                try:
                    current = self._publication_intent_locked(peer, mid)
                except sqlite3.Error:
                    return  # Optional bookkeeping; retain the denial if uncertain.
                for token in tokens:
                    if current is None or current[0] != token:
                        self._completion_veto.pop(token, None)
                        forget_publication_veto(token)

    def _retire_completion_metadata(self, peer, mid, intent, *, unconfirmed=False, resolved=False):
        token, _, _, _, account = intent
        db = self._connection
        if unconfirmed:
            resolved = accounting_confirmed(db, lambda: abandon_publication_event(db, peer, mid, token, account),
                                            phase="abandon")
            if not resolved:
                resolved = failed_publication_accounting(db, "unconfirmed_prior_publication", peer, mid, token, account)
        if resolved:
            accounting_write(db, lambda: retire_publication_event(db, token), phase="retire")
        # Otherwise retain side evidence (possibly an orphan after business
        # commit). It is not a completion, and export can report the uncertainty.

    def _prepare_completion_metadata(self, peer, mid, token, account, identity, completion):
        db = self._connection
        self._track_completion_veto_locked(token, peer, mid)
        reason = "invalid_publication_metadata" if publication_vetoed(token) else None

        def prepare():
            nonlocal reason
            reason = prepare_publication_event(db, peer, mid, token, account, identity, completion)

        if reason is None:
            try:
                if not accounting_write(db, prepare, phase="prepare"):
                    reason = "prepare_write_failed"
            except sqlite3.Error:
                # A real outer rollback remains a real publication error. Keep
                # the local denial too if a prior preparation might survive it.
                self._veto_completion_locked(token, peer, mid)
                raise
        if reason is not None:
            self._veto_completion_locked(token, peer, mid)
            # The separate savepoints ensure a gap failure cannot undo a
            # durable invalidation of the original side metadata.
            accounting_write(db, lambda: invalidate_publication_event(db, token), phase="invalidate")
            failed_publication_accounting(db, reason, peer, mid, token, account,
                                          preparing=True, completion=completion, identity=identity)

    def _replace_realtime_completion_locked(
        self, peer: int, mid: int, kind: str, path: Path, account: str, *, intent, recovered: bool,
    ) -> None:
        db = self._connection
        if intent is not None:
            self._track_completion_veto_locked(intent[0], peer, mid)
        if self._completion_accounting_current_locked():
            if intent is None:
                accounting_write(db, lambda: record_gap(
                    db, "missing_publication_metadata", None, peer, mid, account), phase="record_gap")
            else:
                token, _, identity, _, _ = intent
                resolved = accounting_confirmed(db, lambda: finish_publication_event(
                    db, peer, mid, token, account, identity, recovered=recovered,
                    vetoed=publication_vetoed(token)), phase="completion")
                if not resolved:
                    resolved = failed_publication_accounting(db, "completion_write_failed", peer, mid, token, account)
                self._retire_completion_metadata(peer, mid, intent, resolved=resolved)
        self._connection.execute(
            "DELETE FROM downloaded_media WHERE peer_id=? AND message_id=?", (peer, mid),
        )
        self._record_saved_locked(peer, mid, kind, path, account)
        self._connection.execute(
            "DELETE FROM download_claims WHERE peer_id=? AND message_id=?", (peer, mid),
        )
        self._connection.execute(
            "DELETE FROM realtime_publication WHERE peer_id=? AND message_id=?", (peer, mid),
        )

    def _publication_intent_locked(self, peer: int, mid: int):
        return self._connection.execute(
            """SELECT token, path, identity, kind, account_id
               FROM realtime_publication WHERE peer_id=? AND message_id=?""", (peer, mid),
        ).fetchone()

    def _verify_local_intent(self, intent) -> Path | None:
        path = Path(intent[1])
        try:
            identity = (self._file_identity(path, use_digest=True) if intent[2].startswith("sha256:")
                        else self._file_identity(path))
            return path if identity == intent[2] else None
        except OSError:
            return None  # An unavailable save drive is not evidence of completion.

    def _commit_verified_intent(self, peer, mid, intent, path, *, claim=None) -> bool:
        if self.publication_active(intent):
            return False
        return self._commit_inactive_verified_intent(peer, mid, intent, path, claim=claim)

    def _probe_inactive_publication(self, intent) -> Path | None:
        """Verify media and its owner off-loop; reap only an inactive marker."""
        verified = self._verify_local_intent(intent)
        if verified is None or self.publication_active(intent, defer_reap=True):
            return None
        return verified

    def _commit_inactive_verified_intent(self, peer, mid, intent, path, *, claim=None) -> bool:
        # The token was locked before it could appear in SQLite and is never
        # reused. A publisher found inactive cannot become active again for
        # this token; a replacement always has to pass the exact-row check.
        with self._completion_veto_after_commit(peer, mid), self._realtime_transaction():
            if self._publication_intent_locked(peer, mid) != intent:
                return False
            now = time.time()
            if claim is None:
                if self._has_live_claim_locked(peer, mid, now):
                    return False
            elif not self._owns_claim_locked(claim[0], peer, mid, claim[1], now):
                return False
            self._replace_realtime_completion_locked(peer, mid, intent[3], path, intent[4],
                                                     intent=intent, recovered=True)
            return True

    def publication_intent(self, peer: int, mid: int):
        with self._lock:
            return self._publication_intent_locked(peer, mid)

    def publication_intents(self):
        with self._lock:
            return self._connection.execute(
                "SELECT peer_id, message_id, token, path, identity, kind, account_id "
                "FROM realtime_publication"
            ).fetchall()

    def recover_claimed_realtime_media(self, account: str, peer: int, mid: int, *,
                                       token: str) -> Path | None:
        """Recover a completed local publication before resolving its Telegram post."""
        intent = self.publication_intent(peer, mid)
        if intent is not None:
            path = self._verify_local_intent(intent)
            if path is not None and self._commit_verified_intent(
                peer, mid, intent, path, claim=(account, token),
            ):
                return path
        return None

    def recover_local_realtime_publications(self) -> list[tuple[int, int]]:
        """Reconcile completed publication intents without Telegram or a slot."""
        recovered = []
        for peer, mid, *fields in self.publication_intents():
            intent = tuple(fields)
            path = self._verify_local_intent(intent)
            if path is not None and self._commit_verified_intent(peer, mid, intent, path):
                recovered.append((peer, mid))
        return recovered

    @staticmethod
    def retained_realtime_claim(path: Path, account: str, peer: int, mid: int, token: str,
                                recheck_after: float | None = None) -> bool | None:
        """Check an explicit lease and optional retention in one read-only snapshot."""
        with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro",
                                     uri=True, timeout=0.025)) as db:
            if recheck_after is not None:
                db.execute("BEGIN")
                if not DownloadHistory._recheck_matches(db, account, peer, mid, recheck_after, time.time()):
                    return False
            return DownloadHistory._retained_claim_state(db, account, peer, mid, token, recheck_after)

    @staticmethod
    def _retained_claim_state(db, account: str, peer: int, mid: int, token: str,
                              recheck_after: float | None = None) -> bool | None:
        now = time.time()
        row = db.execute(
            f"""SELECT c.expires_at, EXISTS (SELECT 1 FROM pending_media p
               WHERE p.peer_id=c.peer_id AND p.message_id=c.message_id
                 AND p.realtime=1 AND p.comment_only=0
                 AND NOT EXISTS (SELECT 1 FROM downloaded_media d
                     WHERE d.peer_id=c.peer_id AND d.message_id=c.message_id)
                 AND NOT EXISTS (SELECT 1 FROM account_attempt_backoff b
                     WHERE b.account_id=c.account_id AND b.peer_id=c.peer_id
                       AND b.message_id=c.message_id AND b.retry_after>?)
                 AND NOT EXISTS (SELECT 1 FROM account_unreadable_media u
                     WHERE u.account_id=c.account_id AND u.peer_id=c.peer_id AND u.message_id=c.message_id
                       AND (? IS NULL OR u.retry_after IS NOT ?))
                 AND NOT EXISTS (SELECT 1 FROM media_timeout_retry r
                     WHERE r.peer_id=c.peer_id AND r.message_id=c.message_id)
                 {_MONITOR_NOT_HELD.format(peer="c.peer_id", message="c.message_id")}
                 {_SERVER_DEFERRAL_NOT_HELD.format(peer="c.peer_id", message="c.message_id")})
               FROM download_claims c
               WHERE c.account_id=? AND c.peer_id=? AND c.message_id=?
                 AND c.claim_token=? AND c.expires_at>?""",
            (now, recheck_after, recheck_after, account, peer, mid, token, now),
        ).fetchone()
        return bool(row[1]) if row is not None and row[0] > time.time() else None

    @staticmethod
    def realtime_push_admission(path: Path, account: str, peer: int, mid: int) -> tuple[bool, str | None, int]:
        """Read-only eligibility; a busy ledger leaves the durable queue in charge."""
        with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro",
                                     uri=True, timeout=0.025)) as db:
            reason, revision = DownloadHistory._monitor_file_control(db, peer, mid)
            if reason is not None or DownloadHistory._server_deferral_stopped(db, peer, mid):
                return False, None, revision
            if db.execute(
                """SELECT 1 FROM account_attempt_backoff
                   WHERE account_id=? AND peer_id=? AND message_id=? AND retry_after>?""",
                (account, peer, mid, time.time()),
            ).fetchone():
                return False, None, revision
            if db.execute(
                """SELECT 1 FROM media_timeout_retry
                   WHERE peer_id=? AND message_id=?
                     AND (retry_after IS NULL OR retry_after>?)""",
                (peer, mid, time.time()),
            ).fetchone():
                # The durable queue owns cooldowns and the one alternate attempt.
                return False, None, revision
            if db.execute(
                """SELECT 1 FROM account_unreadable_media
                   WHERE account_id=? AND peer_id=? AND message_id=?
                     AND (retry_after IS NULL OR retry_after>?)""",
                (account, peer, mid, time.time()),
            ).fetchone():
                return False, None, revision
            row = db.execute(
                "SELECT original_path FROM downloaded_media WHERE peer_id=? AND message_id=?",
                (peer, mid),
            ).fetchone()
        return True, row[0] if row else None, revision

    @staticmethod
    def realtime_push_status(path: Path, account: str, peer: int, mid: int) -> tuple[bool, str | None]:
        allowed, saved, _ = DownloadHistory.realtime_push_admission(path, account, peer, mid)
        return allowed, saved

    @staticmethod
    def realtime_push_current(path: Path, peer: int, mid: int, revision: int) -> bool:
        """Read whether an earlier push belongs to this key's current generation."""
        with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro",
                                     uri=True, timeout=0.025)) as db:
            reason, actual = DownloadHistory._monitor_file_control(db, peer, mid)
            return reason is None and actual == revision

    @staticmethod
    def may_start_realtime_push(path: Path, account: str, peer: int, mid: int,
                                expected_size: int | None) -> bool:
        allowed, saved = DownloadHistory.realtime_push_status(path, account, peer, mid)
        return allowed and (not saved or not DownloadHistory._completed_path(saved, expected_size))

    @staticmethod
    def _completed_path(value: str, size: int | None) -> Path | None:
        if not value:
            return None
        path = Path(value)
        try:
            stored = path.lstat()
        except FileNotFoundError:
            # A successful download still counts after archival or cleanup.
            return path
        if (stat.S_ISREG(stored.st_mode) and stored.st_size > 0
                and (size is None or stored.st_size == size)):
            return path
        return None

    def _completed_realtime_row_locked(self, peer: int, mid: int):
        return self._connection.execute(
            "SELECT original_path FROM downloaded_media WHERE peer_id=? AND message_id=?",
            (peer, mid),
        ).fetchone()

    def realtime_publication_state(self, peer: int, mid: int):
        with self._lock:
            return (self._publication_intent_locked(peer, mid),
                    self._completed_realtime_row_locked(peer, mid))

    def publication_source_identity(self, source: Path, size: int) -> str:
        identity = self._file_identity(source)
        if identity is None or source.stat().st_size != size:
            raise OSError("Real-time publication requires a complete staged file")
        return identity

    def _publisher_marker(self, token: str) -> Path:
        # Tokens persisted before this guard existed have no live owner.
        if len(token) != 32 or any(c not in "0123456789abcdef" for c in token):
            raise ValueError("Invalid publication token")
        return self.path.parent / ("." + self.path.name + ".publishing") / token

    @contextmanager
    def publication_owner(self, token: str, *, defer_remove=False):
        """One crash-released OS lock per *active* publication (not per file ever saved).

        The unique token is locked BEFORE it can appear in SQLite. A reader
        finding it inactive cannot race a later resurrection of that token.
        Only our small local ledger directory is touched, not the save drive.
        """
        marker = self._publisher_marker(token)
        marker.parent.mkdir(exist_ok=True)
        handle = marker.open("xb+")
        identity = None
        try:
            with handle:
                if defer_remove:
                    identity = self._marker_identity(handle)
                handle.write(b"0")
                handle.flush()
                if not lock_file(handle):
                    raise OSError("Unable to lock new publication token")
                try:
                    yield
                finally:
                    unlock_file(handle)
        finally:
            # Exclusive creation was successful, and this handle has now
            # closed; a queued unlink never holds the ownership lease.
            if defer_remove:
                defer_marker_removal(marker, identity)
            else:
                try:
                    marker.unlink()
                except (FileNotFoundError, PermissionError):
                    pass

    @staticmethod
    def _marker_identity(handle):
        try:
            return marker_identity(os.fstat(handle.fileno()))
        except OSError:
            return None  # Unknown identity: retain the released marker.

    def publication_active(self, intent, *, reap=True, defer_reap=False, defer_open_retry=False) -> bool:
        if intent is None:
            return False
        try:
            marker = self._publisher_marker(intent[0])
        except ValueError:
            return False
        for delay in (*MARKER_OPEN_DELAYS, None):
            try:
                probe = marker.open("r+b")
            except FileNotFoundError:
                return False
            except OSError as exc:
                if not _can_retry_marker_open(exc):
                    raise
                if defer_open_retry:
                    raise MarkerOpenDeferred(exc) from exc
                if delay is None:
                    raise
                # Synchronous callers probe before opening a SQLite transaction.
                time.sleep(delay)
            else:
                break
        with probe:
            if not lock_file(probe):
                return True
            unlock_file(probe)
            identity = self._marker_identity(probe) if reap and defer_reap else None
        if not reap:
            return False
        # Reap a marker left by a crashed process. Tokens are never reused.
        if defer_reap:
            defer_marker_removal(marker, identity)
            return False
        try:
            marker.unlink()
        except OSError:
            pass  # Reaping is best-effort; owner inactivity is already proven.
        return False

    def finish_realtime_publication_step(
        self, job: PendingMedia, account: str, epoch: str | None, kind: str,
        token: str, source: Path, identity: str, snapshot, *,
        pending_path: Path | None, candidate: Path | None, recovered: Path | None,
        existing: Path | None, publish: Callable[[Path, Path], None],
        claim_token: str | None = None, defer_commit: bool = False, inactive_intent=None,
        hold_revision: int | None = None, completion=None,
    ) -> tuple[str, tuple[Path, bool] | None]:
        """Fence intent, publish without a SQLite lock, then commit that exact intent."""
        peer, mid = job.peer_id, job.message_id
        intent, _ = snapshot

        def eligible():
            if claim_token is not None:
                return self._owns_claim_locked(account, peer, mid, claim_token, time.time())
            return (self._monitor_file_current_locked(peer, mid, hold_revision)
                    and self.realtime_cursor(account, peer, epoch) is not None)

        # Async callers may check the owner off-loop. Honor that proof only
        # for the exact snapshot; a newly published token must be checked.
        if (intent and intent[0] != token and intent != inactive_intent
                and self.publication_active(intent)):
            return "busy", None
        with self._lock, self._completion_veto_after_commit(peer, mid), self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            if not eligible():
                return "finished", None
            if self.realtime_publication_state(peer, mid) != snapshot:
                return "changed", None
            if recovered is not None:
                self._replace_realtime_completion_locked(peer, mid, intent[3], recovered, intent[4],
                                                         intent=intent, recovered=True)
                return "finished", (recovered, False)
            if existing is not None:
                return "finished", (existing, False)
            if pending_path is None:
                assert candidate is not None
                self._connection.execute(
                    """INSERT OR REPLACE INTO realtime_publication
                       (peer_id, message_id, token, account_id, kind, path, identity)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (peer, mid, token, account, kind, str(candidate), identity),
                )
                if intent is not None and intent[0] != token:
                    self._track_completion_veto_locked(intent[0], peer, mid)
                if self._completion_accounting_current_locked():
                    if intent is not None and intent[0] != token:
                        self._retire_completion_metadata(peer, mid, intent, unconfirmed=True)
                    self._prepare_completion_metadata(peer, mid, token, account, identity, completion)
                return "prepared", None
            if intent is None or intent != (token, str(pending_path), identity, kind, account):
                return "finished", None

        # The source stays owned by the caller; only this token can publish.
        # A crash after the no-clobber link/rename leaves enough proof for recovery.
        publish(source, pending_path)

        if defer_commit:
            return "linked", None
        return self.commit_published(job, account, epoch, kind, snapshot, pending_path, claim_token,
                                     hold_revision=hold_revision)

    def commit_published(self, job, account, epoch, kind, snapshot, pending_path, claim_token, *,
                         hold_revision: int | None = None):
        peer, mid = job.peer_id, job.message_id
        with self._lock, self._completion_veto_after_commit(peer, mid), self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            eligible = (self._owns_claim_locked(account, peer, mid, claim_token, time.time())
                        if claim_token is not None else
                        (self._monitor_file_current_locked(peer, mid, hold_revision)
                         and self.realtime_cursor(account, peer, epoch) is not None))
            if not eligible or self.realtime_publication_state(peer, mid) != snapshot:
                # Do not consume a newer claim or replace a newer ledger entry.
                return "finished", None
            intent = snapshot[0]
            self._replace_realtime_completion_locked(peer, mid, kind, pending_path, account,
                                                     intent=intent, recovered=False)
            return "finished", (pending_path, True)

    def publish_realtime_media(self, job: PendingMedia, account_id: str, epoch: str,
                               kind: str, size: int, source: Path,
                               select_path: Callable[[], Path],
                               publish: Callable[[Path, Path], None], *, completion=None,
                               ) -> tuple[Path, bool] | None:
        """Synchronous publisher for callers not running the download loop."""
        with self._lock:
            reason, revision = self._monitor_file_control(self._connection, job.peer_id, job.message_id)
        if reason is not None:
            return None
        source = source.absolute()
        identity = self.publication_source_identity(source, size)
        token = uuid.uuid4().hex
        pending = None
        with self.publication_owner(token):
            while True:
                snapshot = self.realtime_publication_state(job.peer_id, job.message_id)
                intent, completed = snapshot
                recovered = self._verify_local_intent(intent) if intent and intent[0] != token else None
                existing = self._completed_path(completed[0], size) if completed and recovered is None else None
                candidate = (select_path().absolute()
                             if pending is None and recovered is None and existing is None else None)
                phase, result = self.finish_realtime_publication_step(
                    job, account_id, epoch, kind, token, source, identity, snapshot,
                    pending_path=pending, candidate=candidate, recovered=recovered,
                    existing=existing, publish=publish, hold_revision=revision, completion=completion,
                )
                if phase in ("finished", "busy"):
                    return result
                pending = candidate if phase == "prepared" else None

    def publish_claimed_media(
        self, peer_id: int, message_id: int, account_id: str, claim_token: str,
        kind: str, publish: Callable[[], tuple[Path, bool] | None], *,
        now: float | None = None,
    ) -> tuple[Path, bool] | None:
        """Fence final publication and the attributed DB commit to one attempt.

        This compatibility callback reports an already validated local path.
        New staged transfers use a durable intent and finish_realtime_publication_step.
        If the callback declines or raises, the claim and job stay unchanged.
        """
        while True:
            intent = self.publication_intent(peer_id, message_id)
            recovered = self._verify_local_intent(intent) if intent is not None else None
            matched, result = self.finish_claimed_publication(
                peer_id, message_id, account_id, claim_token, kind, publish,
                intent=intent, recovered=recovered, now=now,
            )
            if matched:
                return result

    def finish_claimed_publication(
        self, peer_id: int, message_id: int, account_id: str, claim_token: str,
        kind: str, publish: Callable[[], tuple[Path, bool] | None], *,
        intent, recovered: Path | None, now: float | None = None, inactive_intent=None,
    ) -> tuple[bool, tuple[Path, bool] | None]:
        """Apply a probed snapshot or have the caller retry if the intent changed."""
        if (intent is not None and intent != inactive_intent
                and self.publication_active(intent)):
            return True, None
        with self._lock, self._completion_veto_after_commit(peer_id, message_id), self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            check_time = time.time() if now is None else now
            if not self._owns_claim_locked(account_id, peer_id, message_id, claim_token, check_time):
                return True, None
            if self._publication_intent_locked(peer_id, message_id) != intent:
                return False, None
            if recovered is not None:
                self._replace_realtime_completion_locked(
                    peer_id, message_id, intent[3], recovered, intent[4],
                    intent=intent, recovered=True,
                )
                return True, (recovered, False)
        result = publish()
        if result is None:
            return True, None
        with self._lock, self._completion_veto_after_commit(peer_id, message_id), self._connection:
            self._connection.execute("BEGIN IMMEDIATE")
            check_time = time.time() if now is None else now
            if not self._owns_claim_locked(account_id, peer_id, message_id, claim_token, check_time):
                return True, None
            if self._publication_intent_locked(peer_id, message_id) != intent:
                return True, None
            path, created = result
            if intent is not None:
                self._track_completion_veto_locked(intent[0], peer_id, message_id)
            if (intent is not None or created) and self._completion_accounting_current_locked():
                if intent is not None:
                    self._retire_completion_metadata(peer_id, message_id, intent, unconfirmed=True)
                if created:
                    # This callback has no durable publication ID or verified bytes.
                    db = self._connection
                    accounting_write(db, lambda: record_gap(
                        db, "uncovered_compat_publication", None, peer_id, message_id, account_id, current=True),
                                     phase="record_gap")
            self._record_saved_locked(peer_id, message_id, kind, path, account_id)
            self._connection.execute(
                "DELETE FROM realtime_publication WHERE peer_id=? AND message_id=?",
                (peer_id, message_id),
            )
            self._connection.execute(
                """DELETE FROM download_claims WHERE peer_id=? AND message_id=?
                   AND account_id=? AND claim_token=?""",
                (peer_id, message_id, account_id, claim_token),
            )
            return True, result

    def mark_claim_saved(self, account_id: str, peer_id: int, message_id: int,
                         kind: str, path: Path, *, token: str, now: float | None = None) -> bool:
        """Commit specified completed media (no alternate pathname to select)."""
        return self.publish_claimed_media(
            peer_id, message_id, account_id, token, kind, lambda: (path, False), now=now,
        ) is not None

    def close(self) -> None:
        with self._lock:
            self._connection.close()
