"""Explicit, read-only reports of observed publication events (not traffic measurements).

Each journal has its own SQLite snapshot. A second, indexed token lookup detects
conflicting copies outside the requested window; neither pass is cross-DB atomic.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import tempfile
import time
import uuid
from collections import defaultdict
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from tgdl.download_ledger import (SCHEMA_VERSION, _ENGINES, _FIELDS, _SOURCE_KINDS, _label,
                                  legacy_archive_counts)

REPORT_VERSION = 1
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MAX_INT = 2**63 - 1
_MAX_DATETIME_MS = 253402300799999
_HOUR = 3_600_000
_UUID = re.compile(r"[0-9a-f]{32}")
_ACCOUNT = re.compile(r"[a-z0-9_-]{1,48}")
_BOT_DB = re.compile(r"downloads-[0-9a-f]{64}\.sqlite3")
_ISO_MS = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2})"
    r"(?::([0-9]{2})(?:\.([0-9]{1,3}))?)?(?:Z|([+-])([0-9]{2}):([0-9]{2}))"
)
_RECEIPT = tuple(_FIELDS.split(", "))
_EVENT = (*_RECEIPT, "occurred_ms", "recorded_ms", "recorded_run_id")
_SIDE = (*_RECEIPT, "invalid")
_GAP = ("gap_id", "publication_id", "reason", "recorded_ms", "recorded_run_id",
        "run_id", "account_id", "source_kind", "source_id", "peer_id", "message_id")
_NATIVE = ("token", "account_id", "peer_id", "message_id")
_GAP_REASONS = frozenset({
    "metadata_conflict", "prepare_write_failed", "invalid_publication_metadata",
    "missing_publication_metadata", "ambiguous_recovery", "unconfirmed_prior_publication",
    "completion_write_failed", "uncovered_compat_publication",
})
_TABLES = {
    "download_ledger_schema": (("singleton", "version", "initialized_ms"), ("singleton",)),
    "download_completion_events": (_EVENT, ("publication_id",)),
    "download_event_intent": (_SIDE, ("publication_id",)),
    "download_completion_gaps": (_GAP, ("gap_id",)),
    "realtime_publication": (_NATIVE, ("peer_id", "message_id")),
}


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _integer(value, minimum=0, maximum=_MAX_INT) -> bool:
    return type(value) is int and minimum <= value <= maximum


def _id(value) -> bool:
    return _integer(value, -2**63) and value != 0


def _uuid(value) -> bool:
    return isinstance(value, str) and _UUID.fullmatch(value) is not None


def _account(value) -> bool:
    return isinstance(value, str) and _ACCOUNT.fullmatch(value) is not None


def parse_utc_ms(value: str) -> int:
    """ISO-8601 with an explicit timezone, at most millisecond precision."""
    match = _ISO_MS.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ValueError("Use ISO-8601 with Z or a numeric timezone offset, at most 3 decimal places.")
    year, month, day, hour, minute, second, fraction, sign, offset_hour, offset_minute = match.groups()
    try:
        # datetime.fromisoformat normalizes some invalid offsets (e.g. +08:60).
        # Construct the validated parts directly, including Z and 1-2 decimal
        # places, rather than depending on its expanded Python 3.11 grammar.
        hours, minutes = int(offset_hour or 0), int(offset_minute or 0)
        if hours > 23 or minutes > 59:
            raise ValueError("Invalid timezone offset")
        offset = timedelta(hours=hours, minutes=minutes) * (-1 if sign == "-" else 1)
        instant = datetime(int(year), int(month), int(day), int(hour), int(minute), int(second or 0),
                           int((fraction or "").ljust(3, "0")) * 1000, tzinfo=timezone(offset))
        delta = instant.astimezone(timezone.utc) - _EPOCH
    except (ValueError, OverflowError) as exc:
        raise ValueError("Invalid report timestamp.") from exc
    result = delta.days * 86_400_000 + delta.seconds * 1000 + delta.microseconds // 1000
    if not _integer(result, maximum=_MAX_DATETIME_MS):
        raise ValueError("Report timestamp must be on or after 1970-01-01 UTC.")
    return result


def _utc(value: int) -> str:
    return (_EPOCH + timedelta(milliseconds=value)).isoformat(timespec="milliseconds")


class _Unavailable(Exception):
    def __init__(self, status: str):
        self.status = status


def _plain(path: Path, *, directory=False) -> bool:
    """Do not follow links, junctions or reparse points, including ancestors."""
    try:
        entry = path.lstat()
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise _Unavailable("unreadable") from exc
    if (getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            or not (stat.S_ISDIR(entry.st_mode) if directory else
                    stat.S_ISREG(entry.st_mode) and entry.st_nlink == 1)):
        raise _Unavailable("unsafe_path")
    return True


def _directory(path: Path) -> bool:
    if ".." in path.parts:
        raise _Unavailable("unsafe_path")
    return all(_plain(parent, directory=True) for parent in (*reversed(path.parents), path))


def _check_db(path: Path) -> None:
    if not _directory(path.parent) or not _plain(path):
        raise _Unavailable("missing")
    # SQLite opens its own sidecars. Do not allow a known link to an unrelated file.
    for suffix in ("-wal", "-shm", "-journal"):
        _plain(path.with_name(path.name + suffix))


@dataclass
class _Journal:
    path: Path
    info: dict


def _discover(root: Path) -> tuple[list[_Journal], list[dict]]:
    journals = [_Journal(root / "tgdl_download_history.sqlite3", {"journal": "main", "location": "main"})]
    locations = []
    for kind, folder in (("bot_current", root / "bots" / "history"), ("bot_legacy", root / "miaomiao")):
        info = {"location": kind}
        try:
            files = (sorted((entry for entry in folder.iterdir() if _BOT_DB.fullmatch(entry.name)),
                            key=lambda entry: entry.name) if _directory(folder) else None)
        except (_Unavailable, OSError) as exc:
            info["status"] = exc.status if isinstance(exc, _Unavailable) else "unreadable"
        else:
            info["status"] = "missing" if files is None else "found" if files else "no_journals"
            if files is not None:
                for n, path in enumerate(files, 1):
                    journals.append(_Journal(path, {"journal": f"{kind}-{n}", "location": kind}))
        locations.append(info)
    return journals, locations


def _table(db: sqlite3.Connection, name: str, columns, pk) -> bool:
    if db.execute("SELECT type FROM sqlite_master WHERE name=?", (name,)).fetchone() != ("table",):
        return False
    # Names are compile-time constants, never input.
    info = db.execute(f'PRAGMA table_info("{name}")').fetchall()
    return (set(columns) <= {row[1] for row in info}
            and tuple(row[1] for row in sorted(info, key=lambda row: row[5]) if row[5]) == pk)


def _schema(db: sqlite3.Connection) -> int:
    name = "download_ledger_schema"
    if db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (name,)).fetchone() is None:
        raise _Unavailable("schema_missing")
    if not _table(db, name, *_TABLES[name]):
        raise _Unavailable("schema_incompatible")
    rows = db.execute("SELECT singleton, version, initialized_ms FROM download_ledger_schema").fetchall()
    if len(rows) != 1 or rows[0][0] != 1 or not _integer(rows[0][1]):
        raise _Unavailable("schema_incompatible")
    if rows[0][1] != SCHEMA_VERSION:
        raise _Unavailable("schema_unsupported")
    if not _integer(rows[0][2]) or not all(_table(db, name, *shape) for name, shape in _TABLES.items()):
        raise _Unavailable("schema_incompatible")
    return rows[0][2]


@contextmanager
def _snapshot(path: Path):
    _check_db(path)
    # Normal SQLite locking reads the active WAL, unlike immutable=1 or copying
    # the main file alone. Shared-memory coordination is SQLite's own business.
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.25)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        started = _now_ms()
        initialized = _schema(db)  # establishes this journal's read snapshot
        yield db, initialized, started


def _select(db, fields, table, where="", args=()):
    return db.execute(f"SELECT {', '.join(fields)} FROM {table} {where}", args)


def _receipt(row) -> dict | None:
    value = dict(zip(_RECEIPT, row))
    if not (_uuid(value["publication_id"]) and _uuid(value["run_id"]) and _account(value["account_id"])
            and value["source_kind"] in _SOURCE_KINDS and _id(value["source_id"])
            and _id(value["peer_id"]) and _integer(value["message_id"], 1)
            and (value["bot_media_id"] is None or _integer(value["bot_media_id"], 1))
            and value["engine"] in _ENGINES and _integer(value["saved_bytes"], 1)
            and (value["resumed_payload_bytes"] is None or
                 (value["engine"] == "tdln" and
                  _integer(value["resumed_payload_bytes"], maximum=value["saved_bytes"])))):
        return None
    for name in ("account_label", "source_label"):
        value[name] = _label(value[name])
    return value


def _event(row) -> dict | None:
    value = _receipt(row)
    occurred, recorded, recorder = row[-3:]
    if (value is None or (occurred is not None and not _integer(occurred))
            or not _integer(recorded) or not _uuid(recorder)):
        return None
    return dict(value, occurred_ms=occurred, recorded_ms=recorded, recorded_run_id=recorder)


def _gap(row) -> dict | None:
    value = dict(zip(_GAP, row))
    token, reason = value["publication_id"], value["reason"]
    if not (reason in _GAP_REASONS
            and (_uuid(value["gap_id"]) if token is None else
                 _uuid(token) and value["gap_id"] == f"{token}:{reason}")
            and _integer(value["recorded_ms"]) and _uuid(value["recorded_run_id"])
            and (value["run_id"] is None or _uuid(value["run_id"]))
            and (value["account_id"] is None or _account(value["account_id"]))
            and (value["source_kind"] is None or value["source_kind"] in _SOURCE_KINDS)
            and (value["source_id"] is None or _id(value["source_id"]))
            and _id(value["peer_id"]) and _integer(value["message_id"], 1)):
        return None
    return value


def _native(row) -> dict | None:
    token, account, peer, mid = row
    if not (_uuid(token) and _account(account) and _id(peer) and _integer(mid, 1)):
        return None
    return {"publication_id": token, "account_id": account, "peer_id": peer, "message_id": mid}


def _unconfirmed(db, journal, run_id):
    native = defaultdict(list)
    invalid_native = set()
    side_tokens = set()
    rows = []
    invalid = 0
    for row in _select(db, _NATIVE, "realtime_publication"):
        value = _native(row)
        if value is None:
            invalid += 1
            if _uuid(row[0]):
                invalid_native.add(row[0])
        else:
            native[value["publication_id"]].append(value)
    for row in _select(db, _SIDE, "download_event_intent"):
        value = _receipt(row)
        if _uuid(row[0]):
            side_tokens.add(row[0])
        if value is None or type(row[-1]) is not int or row[-1] not in (0, 1):
            invalid += 1
            if _uuid(row[0]) and (run_id is None or not _uuid(row[1]) or row[1] == run_id):
                rows.append({"type": "unconfirmed_intent", "journal": journal,
                             "publication_id": row[0], "relation": "invalid_side_metadata",
                             "run_id": row[1] if _uuid(row[1]) else None, "invalid": True})
            continue
        if run_id is not None and value["run_id"] != run_id:
            continue
        matches = native.get(value["publication_id"], [])
        key = {k: value[k] for k in _NATIVE[1:]}
        key["publication_id"] = value["publication_id"]
        relation = ("native_metadata_invalid" if value["publication_id"] in invalid_native
                    else "orphan" if not matches else "pending" if matches == [key] else "metadata_mismatch")
        rows.append(dict(value, type="unconfirmed_intent", journal=journal,
                         relation=relation, invalid=bool(row[-1])))
    # Legacy/no side metadata has no trusted original producer run.
    for token, values in native.items():
        if token not in side_tokens:
            for value in values:
                rows.append(dict(value, type="unconfirmed_intent", journal=journal,
                                 relation="native_without_metadata", invalid=None, run_id=None))
    for token in invalid_native - side_tokens:
        rows.append({"type": "unconfirmed_intent", "journal": journal,
                     "publication_id": token, "relation": "native_metadata_invalid",
                     "run_id": None, "invalid": None})
    return rows, invalid


def _read(journal, start, end, run_id):
    info = journal.info
    name = info["journal"]
    try:
        with _snapshot(journal.path) as (db, initialized, started):
            args = (start, end)
            where = "WHERE (occurred_ms IS NULL OR (occurred_ms>=? AND occurred_ms<?))"
            if run_id is not None:
                where += " AND run_id=?"
                args += (run_id,)
            events = list(_select(db, _EVENT, "download_completion_events", where, args))
            known_runs = {row[0] for row in db.execute("SELECT DISTINCT run_id FROM download_completion_events")
                          if _uuid(row[0])}
            gaps = []
            invalid = 0
            where = "" if run_id is None else "WHERE run_id=? OR run_id IS NULL"
            for row in _select(db, _GAP, "download_completion_gaps", where,
                               () if run_id is None else (run_id,)):
                value = _gap(row)
                if value is None:
                    invalid += 1
                else:
                    gaps.append(dict(value, type="gap", journal=name))
            unconfirmed, invalid_intents = _unconfirmed(db, name, run_id)
            legacy = legacy_archive_counts(db)
            if legacy is not None:
                info["legacy_archive"] = legacy
            info.update(status="ok", initialized_ms=initialized, snapshot_started_ms=started,
                        snapshot_finished_ms=_now_ms(), invalid_rows=invalid + invalid_intents)
        return events, gaps + unconfirmed, known_runs
    except _Unavailable as exc:
        info["status"] = exc.status
    except (sqlite3.Error, OSError, UnicodeError):
        info["status"] = "unreadable"
    return [], [], set()


def _observe(records, conflict, journal, row):
    """Keep exact raw fields for comparison, not display labels or logical message IDs."""
    token = row[0]
    if not _uuid(token):
        return
    observations = records.setdefault(token, {})
    if journal in observations and observations[journal] != row:
        conflict[token].add("snapshot_changed")
    observations[journal] = row
    if _event(row) is None:
        conflict[token].add("invalid_event")
    if any(previous != row for previous in observations.values()):
        conflict[token].add("different_receipts")


def _crosscheck(journals, records, conflict):
    """Check selected tokens even in other windows/runs, using the PK index."""
    readable = [journal for journal in journals if journal.info["status"] == "ok"]
    if len(readable) < 2 or not records:
        for journal in readable:
            journal.info["token_check"] = "not_needed" if not records else "single_readable_journal"
        return
    tokens = sorted(records)
    for journal in readable:
        info = journal.info
        name = info["journal"]
        try:
            with _snapshot(journal.path) as (db, initialized, started):
                if initialized != info["initialized_ms"]:
                    raise _Unavailable("snapshot_changed")
                for i in range(0, len(tokens), 400):
                    batch = tokens[i:i + 400]
                    found = set()
                    for row in _select(db, _EVENT, "download_completion_events",
                                       f"WHERE publication_id IN ({','.join('?' for _ in batch)})", batch):
                        found.add(row[0])
                        _observe(records, conflict, name, row)
                    for token in set(batch) - found:
                        if name in records[token]:
                            conflict[token].add("snapshot_changed")
                info.update(token_check="ok", token_check_started_ms=started,
                            token_check_finished_ms=_now_ms())
        except _Unavailable as exc:
            info["token_check"] = exc.status
        except (sqlite3.Error, OSError, UnicodeError):
            info["token_check"] = "unreadable"


def _total(events):
    # SQLite SUM can overflow even when every saved_bytes fits an SQLite INTEGER.
    return {"observed_count": len(events), "saved_bytes": sum(row["saved_bytes"] for row in events)}


def _group(events, fields, label=None):
    groups = defaultdict(list)
    for row in events:
        groups[tuple(row[key] for key in fields)].append(row)
    output = []
    for key, group in sorted(groups.items()):
        item = dict(zip(fields, key))
        item.update(_total(group))
        if label:
            item["observed_labels"] = sorted({row[label] for row in group if row[label]})
        output.append(item)
    return output


def _summary(events, *, hourly=False):
    result = dict(**_total(events),
                  by_account=_group(events, ("account_id",), "account_label"),
                  by_source=_group(events, ("source_kind", "source_id"), "source_label"),
                  by_account_source=_group(events, ("account_id", "source_kind", "source_id"), "source_label"),
                  by_run=_group(events, ("run_id",)))
    if hourly:
        hourly_events = [dict(row, hour_start_ms=row["occurred_ms"] // _HOUR * _HOUR) for row in events]
        result["by_utc_hour"] = _group(hourly_events, ("hour_start_ms",))
        result["by_utc_hour_account"] = _group(hourly_events, ("hour_start_ms", "account_id"), "account_label")
        result["by_utc_hour_account_source"] = _group(
            hourly_events, ("hour_start_ms", "account_id", "source_kind", "source_id"), "source_label")
    return result


@dataclass(frozen=True)
class LedgerReport:
    header: dict
    rows: tuple[dict, ...]

    def json_lines(self):
        yield json.dumps(self.header, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
        for row in self.rows:
            yield json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"


def read_report(root: Path, start_ms: int, end_ms: int, *, run_id: str | None = None) -> LedgerReport:
    """Read only the known journals under a data root, without initializing a profile.

    Totals are observed receipts, not a proof of complete coverage, even at zero.
    Gap/intent rows are per-journal observations, not inferred successful files.
    """
    if not (_integer(start_ms, maximum=_MAX_DATETIME_MS) and
            _integer(end_ms, maximum=_MAX_DATETIME_MS) and start_ms < end_ms):
        raise ValueError("Expected a non-empty UTC millisecond interval.")
    if run_id is not None and not _uuid(run_id):
        raise ValueError("Expected an explicit producer run UUID (32 lowercase hexadecimal digits).")
    root = Path(root).absolute()
    journals, locations = _discover(root)
    other_rows = []
    known_runs = set()
    records, conflict = {}, defaultdict(set)
    for journal in journals:
        selected, other, runs = _read(journal, start_ms, end_ms, run_id)
        other_rows.extend(other)
        known_runs.update(runs)
        for row in selected:
            if _event(row) is None:
                journal.info["invalid_rows"] += 1
            _observe(records, conflict, journal.info["journal"], row)
    _crosscheck(journals, records, conflict)

    window, unknown, duplicate_observations = [], [], 0
    for token, observations in sorted(records.items()):
        if token in conflict:
            other_rows.append({"type": "conflict", "publication_id": token,
                               "journals": sorted(observations), "reasons": sorted(conflict[token])})
            continue
        value = _event(next(iter(observations.values())))
        # Identical copies count once. Distinct real publication IDs never merge.
        duplicate_observations += len(observations) - 1
        value["journals"] = sorted(observations)
        value["type"] = "unknown_time_event" if value["occurred_ms"] is None else "event"
        (unknown if value["occurred_ms"] is None else window).append(value)
    window.sort(key=lambda row: (row["occurred_ms"], row["publication_id"]))
    unknown.sort(key=lambda row: (row["recorded_ms"], row["publication_id"]))
    readable = sum(journal.info["status"] == "ok" for journal in journals)
    header = {
        "type": "header", "format": "tgdl-download-ledger", "version": REPORT_VERSION,
        "ledger_schema_version": SCHEMA_VERSION,
        "start_ms": start_ms, "end_ms": end_ms, "start_utc": _utc(start_ms), "end_utc": _utc(end_ms),
        "interval": "[start,end)", "run_id": run_id, "observed_producer_runs": sorted(known_runs),
        "producer_run_scope": "Run IDs observed in completion journals, not a current-run detector.",
        "created_ms": _now_ms(), "coverage": "partial", "readable_journals": readable,
        "coverage_state": "observed_partial" if readable else "no_readable_journal",
        "coverage_note": "Observed verified publication receipts only; zero does not prove no downloads.",
        "covered": ["durable GUI scheduled/realtime/comment, claimed manual, link/link_comment, Bot"],
        "covered_source_kinds": sorted(_SOURCE_KINDS),
        "uncovered": ["unclaimed CLI/compatibility/old scan retries", "secondary basic groups",
                      "parser/HTTP/torrent", "pre-ledger history", "legacy_v0 archives", "unrecorded accounting failures"],
        "snapshot_policy": "Independent per-journal SQLite snapshots; token checks use later independent snapshots, not a cross-journal transaction.",
        "bot_locations": locations, "journals": [journal.info for journal in journals],
        "duplicate_event_observations": duplicate_observations, "conflicted_publication_ids": len(conflict),
        "window": _summary(window, hourly=True) if readable else None,
        "unknown_time": _summary(unknown) if readable else None,
        "unknown_time_scope": "all recorded unknown-time receipts" if run_id is None else "selected producer run",
        "unconfirmed_scope": "all gaps and current intents" if run_id is None else "selected producer run plus unassigned run",
        "unconfirmed_observations": dict(
            gaps=sum(row["type"] == "gap" for row in other_rows),
            intents=sum(row["type"] == "unconfirmed_intent" for row in other_rows)),
        "byte_semantics": "Exact validated saved payload bytes, not network bytes; resumed_payload_bytes is a validated tdln checkpoint.",
    }
    return LedgerReport(header, tuple(window + unknown + other_rows))


def export_report(root: Path, start_ms: int, end_ms: int, *, run_id: str | None = None) -> Path:
    """Write a unique, complete JSONL snapshot under the existing data root's logs."""
    root = Path(root).absolute()
    report = read_report(root, start_ms, end_ms, run_id=run_id)
    logs = root / "logs"
    try:
        if not _directory(root):
            raise ValueError("Data directory is missing; ledger coverage is unknown and no report was written.")
        if not _directory(logs):
            logs.mkdir(mode=0o700, exist_ok=True)
        if not _directory(logs):
            raise _Unavailable("missing")
    except (_Unavailable, OSError) as exc:
        raise ValueError("Cannot safely write a report under the data log directory.") from exc
    # Unique name: simultaneously issued reports cannot replace each other's
    # newer view, or overwrite an original runtime log.
    name = f"download-ledger-v{REPORT_VERSION}-{start_ms}-{end_ms}-{uuid.uuid4().hex}.jsonl"
    target = logs / name
    pending = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=logs,
                                         prefix=".download-ledger-", suffix=".tmp", delete=False) as out:
            pending = Path(out.name)
            out.writelines(report.json_lines())
            out.flush()
            os.fsync(out.fileno())
        if not _directory(logs) or _plain(target):
            raise _Unavailable("unsafe_path")
        os.replace(pending, target)
        return target
    except (_Unavailable, OSError, UnicodeError) as exc:
        raise ValueError("Could not write a complete download ledger report.") from exc
    finally:
        if pending is not None:
            pending.unlink(missing_ok=True)
