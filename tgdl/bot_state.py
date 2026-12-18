"""Per-account Bot catalog and per-folder scan results. Local only; never contacts Telegram.

Each folder keeps its own result, so changing the selection, switching
accounts or restarting never loses a finished folder. Stored: folder names
and counts, message and media IDs, sizes and caption digests. Never stored:
captions, file names, callback data or anything needed to log in.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
import re
import threading

from tgdl.accounts import AccountRegistry, _checked_directory, _plain_entry
from tgdl.downloader import ANIM_EXTS, IMAGE_EXTS, VIDEO_EXTS
from tgdl.bot_scan import ARCHIVE_SUFFIXES, BOT_ITEM_KINDS, Catalog, Folder, Item, Manifest

STATE_FILE = "bot-state.json"
_VERSION = 1
_LOCK = threading.Lock()


def now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M")


@dataclass(frozen=True)
class FolderResult:
    folder: Folder              # The folder as scanned, including its count then.
    status: str                 # "done" or "stopped"
    scanned_at: str
    reason: str = ""
    manifest: Manifest | None = None
    message_ids: tuple[int, ...] = ()  # Every message of the folder, for re-filtering by ID.
    keywords: tuple[str, ...] = ()     # Ad keywords that produced this manifest.
    # The folder list disagreed with this result since, or a rescan or re-read stopped.
    # A matching count alone never makes it current again; only a full rescan does.
    outdated: bool = False

    @property
    def done(self):
        return self.status == "done" and self.manifest is not None


def folder_key(folder: Folder) -> str:
    return " ".join(folder.name.split()).casefold()


def _counts(rows) -> dict:
    """Folder key -> count for saved ``[page, number, name, count]`` rows; None for a repeated name."""
    counts = {}
    for row in rows:
        key = " ".join(row[2].split()).casefold()
        counts[key] = None if key in counts else row[3]
    return counts


def _item_row(item: Item):
    return [item.message_id, item.grouped_id, item.size, item.kind, item.media_id,
            item.caption_digest, item.archive_suffix, item.message_day, item.media_suffix]


def _positive(value):
    return type(value) is int and 0 < value < 2 ** 63


def _item(folder: Folder, row) -> Item:
    mid, group, size, kind, media_id, caption, archive, day, suffix = row
    allowed = ARCHIVE_SUFFIXES if kind == "archive" else IMAGE_EXTS | VIDEO_EXTS | ANIM_EXTS
    if (not _positive(mid) or not _positive(media_id) or kind not in BOT_ITEM_KINDS
            or (group is not None and type(group) is not int)
            or (size is not None and not _positive(size))
            or not isinstance(caption, str) or not re.fullmatch(r"[0-9a-f]{64}", caption)
            or not isinstance(day, str) or (day and not re.fullmatch(r"[0-9]{8}", day))
            or not isinstance(suffix, str) or (suffix and suffix not in allowed)
            or (kind == "archive") != bool(archive) or (archive and archive not in ARCHIVE_SUFFIXES)):
        raise ValueError
    return Item(folder, mid, group, size, kind, "", media_id, caption, archive, day, suffix)


def _folder(row) -> Folder:
    page, number, name, count = row
    # An empty folder (count 0) is an ordinary row; it must not void the whole list.
    if (not _positive(page) or not _positive(number) or not (count == 0 or _positive(count))
            or not isinstance(name, str) or not name.strip() or len(name) > 256):
        raise ValueError
    return Folder(number, name, count, page)


class BotState:
    """One file per account: ``accounts/<account>/bot-state.json``."""

    def __init__(self, data_root, account_id: str, bot_id: int):
        self.path = Path(data_root) / "accounts" / AccountRegistry.validate(account_id) / STATE_FILE
        self.bot_id = int(bot_id)

    def _snapshot(self) -> dict:
        try:
            if not _checked_directory(self.path.parent) or not _plain_entry(self.path):
                return {}
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError):
            return {}
        return raw if isinstance(raw, dict) and raw.get("version") == _VERSION else {}

    def _entry(self, snapshot) -> dict:
        bots = snapshot.get("bots")
        entry = bots.get(str(self.bot_id)) if isinstance(bots, dict) else None
        return entry if isinstance(entry, dict) else {}

    def load(self):
        """Return (telegram_id, catalog, read_at, {folder key: FolderResult})."""
        entry = self._entry(self._snapshot())
        telegram_id = entry.get("telegram_id")
        if not _positive(telegram_id):
            return None, None, "", {}
        catalog, read_at = None, ""
        raw = entry.get("catalog")
        try:
            if isinstance(raw, dict):
                folders = tuple(map(_folder, raw["folders"]))
                if folders:
                    catalog = Catalog(self.bot_id, folders, str(raw.get("display_name", ""))[:96])
                    read_at = str(raw.get("read_at", ""))[:32]
        except (KeyError, TypeError, ValueError):
            catalog = None
        results = {}
        for key, value in (entry.get("folders") or {}).items():
            try:
                result = self._result(value)
            except (KeyError, TypeError, ValueError):
                continue  # A damaged entry only shows that folder as not scanned.
            if folder_key(result.folder) == key:
                results[key] = result
        return telegram_id, catalog, read_at, results

    def _result(self, raw) -> FolderResult:
        folder = _folder(raw["folder"])
        status = raw["status"]
        if status not in ("done", "stopped"):
            raise ValueError
        reason = str(raw.get("reason", ""))[:300]
        scanned_at = str(raw.get("scanned_at", ""))[:32]
        if status == "stopped":
            return FolderResult(folder, status, scanned_at, reason)
        m = raw["manifest"]
        items = tuple(_item(folder, row) for row in m["items"])
        members = tuple(_item(folder, row) for row in m["album_members"])
        numbers = [m[k] for k in ("received", "filtered", "filtered_groups", "count_only")]
        ids = raw["message_ids"]
        keywords = raw["keywords"]
        # Files saved before the flag existed: a reason on a finished result came from a stop.
        outdated = raw.get("outdated", bool(reason))
        if (any(type(n) is not int or n < 0 for n in numbers) or numbers[0] != folder.count
                or not isinstance(ids, list) or not all(_positive(i) for i in ids)
                or not isinstance(keywords, list) or not all(isinstance(k, str) for k in keywords)
                or type(outdated) is not bool):
            raise ValueError
        manifest = Manifest(self.bot_id, items, numbers[1], (folder,), numbers[0], numbers[2], members, numbers[3])
        return FolderResult(folder, status, scanned_at, reason, manifest, tuple(ids), tuple(keywords), outdated)

    def _update(self, telegram_id: int, change):
        with _LOCK:
            snapshot = self._snapshot() or {"version": _VERSION}
            bots = snapshot.setdefault("bots", {})
            entry = self._entry(snapshot)
            if entry.get("telegram_id") != telegram_id:
                entry = {"telegram_id": telegram_id}  # Another login: old results do not apply.
            change(entry)
            bots[str(self.bot_id)] = entry
            AccountRegistry._write_json(self.path, snapshot)

    def save_catalog(self, telegram_id: int, catalog: Catalog, read_at: str):
        now = _counts([f.page, f.number, f.name, f.count] for f in catalog.folders)

        def change(entry):
            try:
                before = _counts(entry["catalog"]["folders"])
            except (KeyError, IndexError, TypeError, AttributeError):
                before = None
            entry["catalog"] = {
                "read_at": read_at, "display_name": catalog.display_name,
                "folders": [[f.page, f.number, f.name, f.count] for f in catalog.folders],
            }
            # A folder whose count differs now, or already differed in the list saved
            # before (or that is gone), has changed since its scan. Remember that, so a
            # later list with the old count again cannot pass it as current.
            folders = entry.get("folders")
            for key, raw in (folders.items() if isinstance(folders, dict) else ()):
                try:
                    count = raw["folder"][3]
                    changed = raw["status"] == "done" and (
                        count != now.get(key) or (before is not None and count != before.get(key)))
                except (KeyError, IndexError, TypeError):
                    continue  # A damaged entry already loads as not scanned.
                if changed:
                    raw["outdated"] = True
        self._update(telegram_id, change)

    def save_folder(self, telegram_id: int, result: FolderResult, *, rescan: bool = True):
        """Save one folder. A stop on top of finished files keeps them; if it was a
        rescan (not a re-read by ``refilter``), they are outdated until a full rescan."""
        f = result.folder
        raw = {"folder": [f.page, f.number, f.name, f.count], "status": result.status,
               "scanned_at": result.scanned_at, "reason": result.reason}
        if result.done:
            m = result.manifest
            raw |= {
                "manifest": {
                    "items": [_item_row(i) for i in m.items],
                    "album_members": [_item_row(i) for i in m.album_members],
                    "received": m.received, "filtered": m.filtered,
                    "filtered_groups": m.filtered_groups, "count_only": m.count_only,
                },
                "message_ids": list(result.message_ids), "keywords": list(result.keywords),
                "outdated": result.outdated,
            }

        def change(entry):
            folders = entry.setdefault("folders", {})
            if not isinstance(folders, dict):
                folders = entry["folders"] = {}
            if result.status == "stopped" and folder_key(f) in folders:
                previous = folders[folder_key(f)]
                if isinstance(previous, dict) and previous.get("status") == "done":
                    # Keep the finished files available and record why it stopped. A failed
                    # re-read may be a passing error; a successful retry makes them current.
                    if rescan:
                        previous["outdated"] = True
                    else:
                        previous.setdefault("outdated", bool(previous.get("reason")))  # Older file.
                    previous["reason"] = result.reason
                    return
            folders[folder_key(f)] = raw
        self._update(telegram_id, change)


def combine(results) -> Manifest:
    """Merge finished folders into one manifest; the same file is offered once."""
    results = [r for r in results if r.done]
    if not results:
        raise ValueError("no finished folder")
    items, members, completed = {}, [], []
    filtered = groups = received = count_only = 0
    for result in results:
        m = result.manifest
        for item in m.items:
            items.setdefault((item.kind, item.media_id), item)
        members.extend(m.album_members)
        completed.append(result.folder)
        filtered += m.filtered
        groups += m.filtered_groups
        received += m.received
        count_only += m.count_only
    return Manifest(results[0].manifest.bot_id, tuple(items.values()), filtered, tuple(completed),
                    received, groups, tuple(members), count_only)


def folder_status(current: Folder, result: FolderResult | None, downloaded=frozenset()):
    """Short status text and a colour tag for one folder row."""
    if current.count == 0:
        return "空", "muted"
    if result is None:
        return "未扫描", "muted"
    if not result.done or result.reason:
        return "⚠ 已停", "warn"
    change = current.count - result.folder.count
    if change:
        return (f"有更新 +{change}" if change > 0 else "有变化，需重扫"), "accent"
    if result.outdated:
        return "有变化，需重扫", "accent"
    items = result.manifest.items
    if items and all((i.kind, i.media_id) in downloaded for i in items):
        return "已全部下载", "ok"
    return (f"✓ {len(items)} 个附件" if items else "✓ 没有附件"), "ok"
