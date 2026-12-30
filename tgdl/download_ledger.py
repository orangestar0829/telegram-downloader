"""Optional, exact-byte completion accounting alongside the publication journal.

Never use these tables to decide if a Telegram file should be downloaded.
Accounting is deliberately a passenger in the existing SQLite transaction.
"""
from __future__ import annotations

import logging
import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass

from tgdl.account_identity import account_identity
from tgdl.log_store import redact

SCHEMA_VERSION = 1
_SQL_INT_MAX = 2**63 - 1
_SQL_INT_MIN = -2**63
_LOG = logging.getLogger(__name__)
_RUN_ID = uuid.uuid4().hex
_MAX_UNRESOLVED_VETOES = 64
_VETO_LOCK = threading.Lock()
_UNRESOLVED_VETOES: set[str] = set()
_VETO_OVERFLOW = False
_SOURCE_KINDS = frozenset({"scheduled", "realtime", "comment", "manual", "link", "link_comment", "bot"})
_ENGINES = frozenset({"native_direct", "native_chunked", "native_fallback", "tdln"})


def _reset_run_after_fork() -> None:
    global _RUN_ID, _VETO_LOCK, _UNRESOLVED_VETOES, _VETO_OVERFLOW
    _RUN_ID = uuid.uuid4().hex
    _VETO_LOCK = threading.Lock()  # Never inherit a lock held by another parent thread.
    _UNRESOLVED_VETOES = set()
    _VETO_OVERFLOW = False


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_run_after_fork)


def accounting_process_available() -> bool:
    with _VETO_LOCK:
        return not _VETO_OVERFLOW


def remember_publication_veto(token: str) -> None:
    global _VETO_OVERFLOW
    with _VETO_LOCK:
        if _VETO_OVERFLOW:
            return
        if token not in _UNRESOLVED_VETOES and len(_UNRESOLVED_VETOES) >= _MAX_UNRESOLVED_VETOES:
            _VETO_OVERFLOW = True
            _UNRESOLVED_VETOES.clear()
        else:
            # The existing publisher UUID is globally unique. No DB paths,
            # account guesses or file keys are needed to share this denial.
            _UNRESOLVED_VETOES.add(token)
            return
    _LOG.warning("[下载流水] 未核实的统计否决达到上限；本进程已停止统计写入")


def publication_vetoed(token: str) -> bool:
    with _VETO_LOCK:
        return _VETO_OVERFLOW or token in _UNRESOLVED_VETOES


def forget_publication_veto(token: str) -> None:
    with _VETO_LOCK:
        _UNRESOLVED_VETOES.discard(token)


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _label(value) -> str | None:
    # Labels are optional snapshots, never credentials or a target URL.
    if not isinstance(value, str):
        return None
    # Normalize once before redaction; the result is safe to validate again
    # at prepare without accidentally exposing one of the original lines.
    value = " ".join(value[:4096].splitlines())
    value = redact(value).strip()[:100]
    try:
        value.encode("utf-8")
    except UnicodeError:
        return None
    return value or None


@dataclass(frozen=True)
class CompletionSource:
    account_id: str
    source_kind: str
    source_id: int | None
    source_label: str | None = None
    account_label: str | None = None
    bot_media_id: int | None = None


def completion_source(account: str, kind: str, source_id: int | None, title=None,
                      *, bot_media_id: int | None = None) -> CompletionSource:
    """Called by the real task owner; no additional Telegram or disk lookup."""
    label = account_identity.label(account) if isinstance(account, str) else None
    return CompletionSource(account, kind, source_id, _label(title),
                            _label(label) if label not in {"未登录账号", "原账号（未登录）"} else None,
                            bot_media_id)


@dataclass(frozen=True)
class CompletionReceipt:
    source: CompletionSource
    engine: str
    saved_bytes: int
    # A validated tdln payload checkpoint, NOT wire bytes or retry traffic.
    resumed_payload_bytes: int | None = None


def _integer(value, *, minimum=0, maximum=_SQL_INT_MAX) -> bool:
    return type(value) is int and minimum <= value <= maximum


def _identity_size(identity: str, *, stable_only: bool) -> int | None:
    # publication_source_identity already verified these facts outside the
    # writer lock. Digest equality alone is NOT evidence our link occurred.
    if not isinstance(identity, str):
        return None
    try:
        parts = identity.split(":")
        if not stable_only and len(parts) == 3 and parts[0] == "sha256":
            size = int(parts[1])
        elif len(parts) == 4:
            _dev, inode, size, _mtime = map(int, parts)
            if inode <= 0:
                return None
        else:
            return None
        return size if _integer(size, minimum=1) else None
    except ValueError:
        return None


_SCHEMA_DDL = {
    "download_ledger_schema": """CREATE TABLE IF NOT EXISTS download_ledger_schema (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        version INTEGER NOT NULL, initialized_ms INTEGER NOT NULL)""",
    "download_event_intent": """CREATE TABLE IF NOT EXISTS download_event_intent (
        publication_id TEXT PRIMARY KEY NOT NULL,
        run_id TEXT NOT NULL, account_id TEXT NOT NULL, account_label TEXT,
        source_kind TEXT NOT NULL, source_id INTEGER NOT NULL CHECK(typeof(source_id)='integer' AND source_id!=0),
        source_label TEXT,
        peer_id INTEGER NOT NULL CHECK(typeof(peer_id)='integer' AND peer_id!=0),
        message_id INTEGER NOT NULL CHECK(typeof(message_id)='integer' AND message_id>0),
        bot_media_id INTEGER CHECK(bot_media_id IS NULL OR (typeof(bot_media_id)='integer' AND bot_media_id>0)),
        engine TEXT NOT NULL,
        saved_bytes INTEGER NOT NULL CHECK(typeof(saved_bytes)='integer' AND saved_bytes>0),
        resumed_payload_bytes INTEGER CHECK(resumed_payload_bytes IS NULL OR
            (typeof(resumed_payload_bytes)='integer' AND resumed_payload_bytes>=0
             AND resumed_payload_bytes<=saved_bytes)),
        invalid INTEGER NOT NULL DEFAULT 0 CHECK(invalid IN (0,1)))""",
    "download_completion_events": """CREATE TABLE IF NOT EXISTS download_completion_events (
        publication_id TEXT PRIMARY KEY NOT NULL,
        run_id TEXT NOT NULL, account_id TEXT NOT NULL, account_label TEXT,
        source_kind TEXT NOT NULL, source_id INTEGER NOT NULL CHECK(typeof(source_id)='integer' AND source_id!=0),
        source_label TEXT,
        peer_id INTEGER NOT NULL CHECK(typeof(peer_id)='integer' AND peer_id!=0),
        message_id INTEGER NOT NULL CHECK(typeof(message_id)='integer' AND message_id>0),
        bot_media_id INTEGER CHECK(bot_media_id IS NULL OR (typeof(bot_media_id)='integer' AND bot_media_id>0)),
        engine TEXT NOT NULL,
        saved_bytes INTEGER NOT NULL CHECK(typeof(saved_bytes)='integer' AND saved_bytes>0),
        resumed_payload_bytes INTEGER CHECK(resumed_payload_bytes IS NULL OR
            (typeof(resumed_payload_bytes)='integer' AND resumed_payload_bytes>=0
             AND resumed_payload_bytes<=saved_bytes)),
        occurred_ms INTEGER CHECK(occurred_ms IS NULL OR (typeof(occurred_ms)='integer' AND occurred_ms>=0)),
        recorded_ms INTEGER NOT NULL CHECK(typeof(recorded_ms)='integer' AND recorded_ms>=0),
        recorded_run_id TEXT NOT NULL)""",
    "download_events_occurred_idx": """CREATE INDEX IF NOT EXISTS download_events_occurred_idx
        ON download_completion_events(occurred_ms)""",
    "download_events_run_idx": """CREATE INDEX IF NOT EXISTS download_events_run_idx
        ON download_completion_events(run_id, occurred_ms)""",
    "download_completion_gaps": """CREATE TABLE IF NOT EXISTS download_completion_gaps (
        gap_id TEXT PRIMARY KEY NOT NULL, publication_id TEXT,
        reason TEXT NOT NULL, recorded_ms INTEGER NOT NULL,
        recorded_run_id TEXT NOT NULL, run_id TEXT, account_id TEXT,
        source_kind TEXT, source_id INTEGER, peer_id INTEGER, message_id INTEGER)""",
    "download_gaps_recorded_idx": """CREATE INDEX IF NOT EXISTS download_gaps_recorded_idx
        ON download_completion_gaps(recorded_ms)""",
}

# Exact layout from the original pre-versioned preview, not an arbitrary
# incomplete v1 journal. Its trigger must never follow a renamed side table.
_LEGACY_DDL = {
    "download_event_intent": """CREATE TABLE IF NOT EXISTS download_event_intent (
        peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
        publication_id TEXT NOT NULL, run_id TEXT NOT NULL,
        source_kind TEXT NOT NULL, saved_bytes INTEGER NOT NULL CHECK(saved_bytes>0),
        PRIMARY KEY (peer_id, message_id))""",
    "download_completion_events": """CREATE TABLE IF NOT EXISTS download_completion_events (
        publication_id TEXT PRIMARY KEY NOT NULL,
        occurred_ms INTEGER,
        run_id TEXT NOT NULL,
        account_id TEXT NOT NULL,
        source_kind TEXT NOT NULL,
        peer_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        saved_bytes INTEGER NOT NULL CHECK(saved_bytes>0))""",
    "download_event_retire_intent": """CREATE TRIGGER IF NOT EXISTS download_event_retire_intent
        AFTER DELETE ON realtime_publication
        BEGIN DELETE FROM download_event_intent
        WHERE peer_id=OLD.peer_id AND message_id=OLD.message_id; END""",
}
_LEGACY_TABLES = ("download_event_intent", "download_completion_events")
_LEGACY_ARCHIVES = tuple(name + "_legacy_v0" for name in _LEGACY_TABLES)
_EVENT_INDEXES = ("download_events_occurred_idx", "download_events_run_idx")
_MARKER = "download_ledger_schema"
_GAP_OBJECTS = ("download_completion_gaps", "download_gaps_recorded_idx")
_LEGACY_DDL.update({name: _SCHEMA_DDL[name] for name in _EVENT_INDEXES})
_ARCHIVE_DDL = {archive: _LEGACY_DDL[table].replace(
    "EXISTS " + table, "EXISTS " + archive, 1)
    for table, archive in zip(_LEGACY_TABLES, _LEGACY_ARCHIVES)}

# Check actual column order, affinity and primary-key position, as well as
# the known CREATE statements (including constraints/defaults and ownership).
_RECEIPT_COLUMNS = ("publication_id", "run_id", "account_id", "account_label",
                    "source_kind", "source_id", "source_label", "peer_id", "message_id",
                    "bot_media_id", "engine", "saved_bytes", "resumed_payload_bytes")
_CURRENT_COLUMNS = {
    _MARKER: (("singleton", "version", "initialized_ms"), ("singleton",)),
    "download_event_intent": ((*_RECEIPT_COLUMNS, "invalid"), ("publication_id",)),
    "download_completion_events": ((*_RECEIPT_COLUMNS, "occurred_ms", "recorded_ms", "recorded_run_id"),
                                   ("publication_id",)),
    "download_completion_gaps": (("gap_id", "publication_id", "reason", "recorded_ms",
                                  "recorded_run_id", "run_id", "account_id", "source_kind",
                                  "source_id", "peer_id", "message_id"), ("gap_id",)),
}
_LEGACY_COLUMNS = {
    "download_event_intent": (("peer_id", "message_id", "publication_id", "run_id",
                               "source_kind", "saved_bytes"), ("peer_id", "message_id")),
    "download_completion_events": (("publication_id", "occurred_ms", "run_id", "account_id",
                                    "source_kind", "peer_id", "message_id", "saved_bytes"), ("publication_id",)),
}
_ARCHIVE_COLUMNS = {archive: _LEGACY_COLUMNS[table]
                    for table, archive in zip(_LEGACY_TABLES, _LEGACY_ARCHIVES)}
_INTEGER_COLUMNS = frozenset(("singleton", "version", "initialized_ms", "invalid", "source_id",
                              "peer_id", "message_id", "bot_media_id", "saved_bytes",
                              "resumed_payload_bytes", "occurred_ms", "recorded_ms"))
_KNOWN_OBJECTS = tuple(dict.fromkeys((*_SCHEMA_DDL, *_LEGACY_DDL, *_LEGACY_ARCHIVES)))


class _SchemaError(ValueError):
    """Fixed diagnostic category, no content derived from user records."""


def _schema_catalog(db: sqlite3.Connection) -> dict:
    return {name.casefold(): (kind, owner, sql) for kind, name, owner, sql in db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name COLLATE NOCASE IN ("
        + ",".join("?" for _ in _KNOWN_OBJECTS) + ")", _KNOWN_OBJECTS)}


def _canonical_ddl(sql):
    # Ignore only SQLite's formatting differences. Preserve quoted string
    # literals exactly (e.g. the CHECK constraints); quotes around a renamed
    # identifier are the one identifier spelling SQLite itself introduces.
    if not isinstance(sql, str):
        return None
    tokens = re.findall(r"""'(?:''|[^'])*'|"(?:""|[^"])*"|[a-zA-Z_][a-zA-Z_0-9]*|[0-9]+|[^\s]""", sql)
    tokens = [part if part.startswith("'") else part.strip('"').casefold() for part in tokens]
    if tokens[2:5] == ["if", "not", "exists"]:
        del tokens[2:5]
    if tokens and tokens[-1] == ";":
        tokens.pop()
    return tuple(tokens)


def _matches(db, catalog, ddl, columns) -> bool:
    for name, expected in ddl.items():
        row = catalog.get(name)
        if row is None or _canonical_ddl(row[2]) != _canonical_ddl(expected):
            return False
        if name in columns:
            names, pk = columns[name]
            if row[:2] != ("table", name):
                return False
            shape = tuple((r[1], r[2].upper(), r[5]) for r in db.execute(f'PRAGMA table_info("{name}")'))
            expected_shape = tuple((field, "INTEGER" if field in _INTEGER_COLUMNS else "TEXT",
                                    pk.index(field) + 1 if field in pk else 0) for field in names)
            if shape != expected_shape:
                return False
        elif name in _EVENT_INDEXES and row[:2] != ("index", "download_completion_events"):
            return False
        elif name == "download_gaps_recorded_idx" and row[:2] != ("index", "download_completion_gaps"):
            return False
        elif name == "download_event_retire_intent" and row[:2] != ("trigger", "realtime_publication"):
            return False
    return True


def _marker_current(db) -> bool:
    rows = db.execute("SELECT singleton,version,initialized_ms FROM download_ledger_schema LIMIT 2").fetchall()
    return (len(rows) == 1 and rows[0][:2] == (1, SCHEMA_VERSION)
            and all(type(value) is int for value in rows[0]) and _integer(rows[0][2]))


def _archive_valid(db, catalog) -> bool:
    present = set(_LEGACY_ARCHIVES).intersection(catalog)
    return not present or _matches(db, catalog, _ARCHIVE_DDL, _ARCHIVE_COLUMNS)


def _current_layout(db, catalog) -> bool:
    return ("download_event_retire_intent" not in catalog
            and _matches(db, catalog, _SCHEMA_DDL, _CURRENT_COLUMNS)
            and _archive_valid(db, catalog))


def legacy_archive_counts(db) -> dict | None:
    """Read-only archive metadata; old rows lack the v1 receipt contract."""
    catalog = _schema_catalog(db)
    if not set(_LEGACY_ARCHIVES).intersection(catalog):
        return None
    if not _archive_valid(db, catalog):
        return {"status": "schema_incompatible"}
    return {"status": "archived_v0",
            "intent_count": db.execute("SELECT COUNT(*) FROM download_event_intent_legacy_v0").fetchone()[0],
            "event_count": db.execute("SELECT COUNT(*) FROM download_completion_events_legacy_v0").fetchone()[0],
            "scope": "all archived rows, excluded from v1 totals"}


def _migrate_known_legacy(db, catalog) -> None:
    if set(_LEGACY_ARCHIVES).intersection(catalog):
        raise _SchemaError("archive_collision")
    # The old preview has either no marker/gap tables, or the precise hybrid
    # created by the faulty v1 initialization. Preserve already recorded gaps.
    new_objects = {_MARKER, *_GAP_OBJECTS} & set(catalog)
    if new_objects and (new_objects != {_MARKER, *_GAP_OBJECTS}
                        or not _matches(db, catalog, {name: _SCHEMA_DDL[name] for name in new_objects},
                                        _CURRENT_COLUMNS)
                        or not _marker_current(db)):
        raise _SchemaError("schema_incompatible")
    if not _matches(db, catalog, _LEGACY_DDL, _LEGACY_COLUMNS):
        raise _SchemaError("schema_incompatible")

    # ALTER TABLE may rewrite dependent definitions. Refuse unknown objects
    # referencing either legacy table rather than changing any business SQL.
    for kind, name, owner, sql in db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE sql IS NOT NULL"):
        if name not in _LEGACY_DDL and name not in _SCHEMA_DDL and (
                owner in (*_LEGACY_TABLES, _MARKER, *_LEGACY_ARCHIVES) or re.search(
                    r"\b(?:download_event_intent|download_completion_events|download_ledger_schema|"
                    r"download_event_intent_legacy_v0|download_completion_events_legacy_v0)\b",
                    sql, re.IGNORECASE)):
            raise _SchemaError("schema_dependency_conflict")
    db.execute("DROP TRIGGER download_event_retire_intent")
    for name in _EVENT_INDEXES:
        db.execute(f"DROP INDEX {name}")
    for table, archive in zip(_LEGACY_TABLES, _LEGACY_ARCHIVES):
        db.execute(f"ALTER TABLE {table} RENAME TO {archive}")
    for name, ddl in _SCHEMA_DDL.items():
        if name not in new_objects:
            db.execute(ddl)
    if not _current_layout(db, _schema_catalog(db)):
        raise _SchemaError("schema_incompatible")
    # A polluted marker was not proof of working v1 coverage; replace only its
    # support-start time after the full new structure has been verified.
    if _MARKER in new_objects:
        db.execute("UPDATE download_ledger_schema SET initialized_ms=? WHERE singleton=1", (_now_ms(),))
    else:
        db.execute("INSERT INTO download_ledger_schema VALUES (1, ?, ?)", (SCHEMA_VERSION, _now_ms()))
    if not _marker_current(db):
        raise _SchemaError("schema_incompatible")


def initialize_publication_events(db: sqlite3.Connection) -> None:
    """Verify or migrate only the known layout in the existing savepoint."""
    catalog = _schema_catalog(db)
    if not catalog:
        for ddl in _SCHEMA_DDL.values():
            db.execute(ddl)
        if not _current_layout(db, _schema_catalog(db)):
            raise _SchemaError("schema_incompatible")
        db.execute("INSERT INTO download_ledger_schema VALUES (1, ?, ?)", (SCHEMA_VERSION, _now_ms()))
        if not _marker_current(db):
            raise _SchemaError("schema_incompatible")
        return
    if _MARKER in catalog:
        if not _matches(db, catalog, {_MARKER: _SCHEMA_DDL[_MARKER]}, _CURRENT_COLUMNS):
            raise _SchemaError("schema_incompatible")
        if not _marker_current(db):
            raise _SchemaError("schema_unsupported")
        if _current_layout(db, catalog):
            return
    # Nothing outside the exact old pair is ever renamed or recreated.
    _migrate_known_legacy(db, catalog)


_FIELDS = ", ".join(_RECEIPT_COLUMNS)


def accounting_schema_current(db: sqlite3.Connection, previous_cookie: int | None) -> int | None:
    """Recheck the marker each transaction, full layout on actual schema DDL."""
    try:
        cookie = db.execute("PRAGMA schema_version").fetchone()[0]
        valid = ((cookie == previous_cookie or _current_layout(db, _schema_catalog(db)))
                 and _marker_current(db))
    except sqlite3.Error as exc:
        if not db.in_transaction:
            raise
        _LOG.warning("[下载流水] 统计结构或版本不可核实；已停止本连接统计写入 (phase=schema_check, %s)",
                     _failure_details(exc))
        return None
    if not valid:
        _LOG.warning("[下载流水] 统计结构或版本不可核实；已停止本连接统计写入 (phase=schema_check, schema=not_current)")
    return cookie if valid else None


def _failure_details(exc) -> str:
    # Only SQLite's fixed error name/code or an allowlisted schema category.
    name = getattr(exc, "sqlite_errorname", None)
    code = getattr(exc, "sqlite_errorcode", None)
    if isinstance(name, str) and re.fullmatch(r"SQLITE_[A-Z0-9_]+", name) and type(code) is int:
        return f"{type(exc).__name__}, {name}/{code}"
    if isinstance(exc, _SchemaError) and exc.args[0] in {
            "schema_incompatible", "schema_unsupported", "archive_collision", "schema_dependency_conflict"}:
        return f"schema={exc.args[0]}"
    return type(exc).__name__


def accounting_write(db: sqlite3.Connection, work, *, phase: str) -> bool:
    """Fail open for optional accounting, never for the actual business transaction.

    A fatal SQLite error that rolled back the outer transaction, or an
    inability to restore the savepoint, must follow the original error path.
    """
    if not db.in_transaction:
        raise RuntimeError("Download accounting requires the publisher's transaction")
    try:
        db.execute("SAVEPOINT download_accounting")
    except sqlite3.Error as exc:
        if not db.in_transaction:
            raise
        _LOG.warning("[下载流水] 统计写入不可用；覆盖不完整 (phase=%s, %s)", phase, _failure_details(exc))
        return False
    try:
        work()
    except (sqlite3.Error, ValueError, TypeError, OverflowError) as exc:
        if not db.in_transaction:
            raise
        db.execute("ROLLBACK TO download_accounting")
        db.execute("RELEASE download_accounting")
        _LOG.warning("[下载流水] 统计记录未写入；覆盖不完整 (phase=%s, %s)", phase, _failure_details(exc))
        return False
    db.execute("RELEASE download_accounting")
    return True


def accounting_confirmed(db, work, *, phase: str) -> bool:
    """Both the savepoint and the actual event/gap acknowledgement must succeed."""
    confirmed = False

    def write():
        nonlocal confirmed
        confirmed = work()

    return accounting_write(db, write, phase=phase) and confirmed


def _intent(db, token):
    return db.execute(f"SELECT {_FIELDS} FROM download_event_intent WHERE publication_id=?", (token,)).fetchone()


def _event(db, token):
    return db.execute(f"SELECT {_FIELDS} FROM download_completion_events WHERE publication_id=?", (token,)).fetchone()


def record_gap(db, reason, token, peer, mid, account, *, row=None, run_id=None, current=False) -> bool:
    # Never invent an old account/run/source from a new recovery worker.
    if row is not None:
        run_id, account, source_kind, source_id = row[1], row[2], row[4], row[5]
    else:
        source_kind = source_id = None
        if current:
            run_id = _RUN_ID
    gap_id = f"{token}:{reason}" if token is not None else uuid.uuid4().hex
    db.execute("""INSERT INTO download_completion_gaps
        (gap_id, publication_id, reason, recorded_ms, recorded_run_id, run_id,
         account_id, source_kind, source_id, peer_id, message_id)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(gap_id) DO NOTHING""",
        (gap_id, token, reason, _now_ms(), _RUN_ID, run_id, account, source_kind, source_id, peer, mid))
    # SQL success alone does not prove insertion (for example RAISE(IGNORE)).
    return db.execute("SELECT 1 FROM download_completion_gaps WHERE gap_id=? AND publication_id IS ? AND reason=?",
                      (gap_id, token, reason)).fetchone() is not None


def _veto_gap(db, token) -> str | None:
    for reason in ("metadata_conflict", "prepare_write_failed", "invalid_publication_metadata"):
        if db.execute("SELECT 1 FROM download_completion_gaps WHERE gap_id=? AND publication_id=? AND reason=?",
                      (f"{token}:{reason}", token, reason)).fetchone() is not None:
            return reason
    return None


def _invalid_intent(db, token) -> bool:
    row = db.execute("SELECT invalid FROM download_event_intent WHERE publication_id=?", (token,)).fetchone()
    return row is not None and row != (0,)


def invalidate_publication_event(db, token) -> None:
    # Independent of gap insertion: retain the original metadata and put it
    # beyond use as evidence of a successful completed download.
    db.execute("UPDATE download_event_intent SET invalid=1 WHERE publication_id=?", (token,))


def _values(token, peer, mid, account, receipt, identity):
    if not isinstance(receipt, CompletionReceipt) or not isinstance(receipt.source, CompletionSource):
        raise ValueError("Invalid publication accounting receipt")
    source = receipt.source
    if (not isinstance(account, str) or not account or source.account_id != account
            or not isinstance(source.source_kind, str) or source.source_kind not in _SOURCE_KINDS
            or not _integer(source.source_id, minimum=_SQL_INT_MIN) or source.source_id == 0
            or not _integer(peer, minimum=_SQL_INT_MIN) or peer == 0 or not _integer(mid, minimum=1)
            or not isinstance(receipt.engine, str) or receipt.engine not in _ENGINES
            or not _integer(receipt.saved_bytes, minimum=1)
            or _identity_size(identity, stable_only=False) != receipt.saved_bytes
            or (source.bot_media_id is not None and not _integer(source.bot_media_id, minimum=1))
            or (receipt.resumed_payload_bytes is not None and
                not (receipt.engine == "tdln" and _integer(receipt.resumed_payload_bytes, maximum=receipt.saved_bytes)))):
        raise ValueError("Invalid publication accounting metadata")
    return (token, _RUN_ID, account, _label(source.account_label), source.source_kind, source.source_id,
            _label(source.source_label), peer, mid, source.bot_media_id, receipt.engine,
            receipt.saved_bytes, receipt.resumed_payload_bytes)


def prepare_publication_event(db, peer, mid, token, account, identity, receipt) -> str | None:
    """Return a reason to veto this token, or None for an ordinary preparation."""
    veto = _veto_gap(db, token)
    if veto is not None or _invalid_intent(db, token):
        return veto or "invalid_publication_metadata"
    old = _intent(db, token) or _event(db, token)
    if receipt is None:
        # A compatibility publisher may have no source context. Never guess.
        return "metadata_conflict" if old is not None else None
    row = _values(token, peer, mid, account, receipt, identity)
    if old is not None and old != row:
        # The caller must persist the veto and the gap in independent
        # savepoints, so a failed gap cannot erase the invalidation.
        return "metadata_conflict"
    db.execute(f"INSERT INTO download_event_intent ({_FIELDS}) VALUES ({','.join('?' for _ in row)}) "
               "ON CONFLICT(publication_id) DO NOTHING", row)
    return None if _intent(db, token) == row else "prepare_write_failed"


def finish_publication_event(db, peer, mid, token, account, identity, *, recovered: bool,
                             vetoed: bool = False) -> bool:
    """Return True only for a confirmed event or durable explicit gap."""
    row = _intent(db, token)
    old = _event(db, token)
    if _veto_gap(db, token) is not None:
        return True
    if vetoed or publication_vetoed(token) or _invalid_intent(db, token):
        return record_gap(db, "invalid_publication_metadata", token, peer, mid, account, row=row or old)
    if row is None:
        if old is None:
            return record_gap(db, "missing_publication_metadata", token, peer, mid, account)
        if (old[7], old[8], old[2]) != (peer, mid, account):
            return record_gap(db, "metadata_conflict", token, peer, mid, account, row=old)
        return True
    if ((row[7], row[8], row[2]) != (peer, mid, account)
            or _identity_size(identity, stable_only=False) != row[11]
            or (old is not None and old != row)):
        return record_gap(db, "metadata_conflict", token, peer, mid, account, row=row)
    if old is not None:
        return True  # Idempotent; never replace an earlier completion timestamp.
    if recovered and _identity_size(identity, stable_only=True) != row[11]:
        return record_gap(db, "ambiguous_recovery", token, peer, mid, account, row=row)
    recorded = _now_ms()
    completed_row = (*row, None if recovered else recorded, recorded, _RUN_ID)
    db.execute(f"INSERT INTO download_completion_events ({_FIELDS}, occurred_ms, recorded_ms, recorded_run_id) "
               f"VALUES ({','.join('?' for _ in range(len(row)+3))})", completed_row)
    found = db.execute(f"SELECT {_FIELDS}, occurred_ms, recorded_ms, recorded_run_id "
                       "FROM download_completion_events WHERE publication_id=?", (token,)).fetchone()
    if found is not None and found != completed_row:
        raise ValueError("Unexpected completion receipt")  # roll back optional write
    return found == completed_row


def abandon_publication_event(db, peer, mid, token, account) -> bool:
    # This is uncertainty, not a claim that a physical publish was lost.
    return record_gap(db, "unconfirmed_prior_publication", token, peer, mid, account, row=_intent(db, token))


def failed_publication_accounting(db, reason, peer, mid, token, account, *, preparing=False,
                                  completion=None, identity=None) -> bool:
    # Isolated second attempt, even after the event's trigger/constraint failed.
    recorded = False

    def write():
        nonlocal recorded
        try:
            row = _intent(db, token)
        except sqlite3.Error:
            if not db.in_transaction:
                raise
            row = None  # An absent/malformed side table need not hide a known gap.
        if row is None and preparing and completion is not None:
            try:
                row = _values(token, peer, mid, account, completion, identity)
            except (ValueError, TypeError, OverflowError):
                pass  # Keep only what this failed attempt actually established.
        recorded = record_gap(db, reason, token, peer, mid, account, row=row, current=preparing)
    return accounting_write(db, write, phase="record_gap") and recorded


def retire_publication_event(db, token) -> None:
    db.execute("DELETE FROM download_event_intent WHERE publication_id=?", (token,))
