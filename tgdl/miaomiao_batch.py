"""Explicit, serialized catalog traversal. No download jobs or stored Bot replies."""
from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import date
from hashlib import sha256
import json
import re
from pathlib import Path
import sqlite3
import unicodedata

from tgdl.disk_probe import finish_file_write
from tgdl.accounts import _checked_directory, _plain_entry
from tgdl.bot_plugins import LEGACY_PLUGIN_ID, BotPlugin, PluginPin
from tgdl.downloader import ANIM_EXTS, IMAGE_EXTS, VIDEO_EXTS
from tgdl.miaomiao_bot import (
    ARCHIVE_SUFFIXES, BOT_ITEM_KINDS, BotError, Catalog, Folder, Item, Manifest,
    _MAX_WINDOW, ScanBudget,
    _ScanStop, _Trial, _retained_manifest, _rpc, _scan_folder, resolve_bot, validate_bot_username,
)


# v1 discarded duplicate album members. Never infer their IDs from a page,
# or resume those older checkpoints as if they were fully verified.
_SCHEMA = 2


@dataclass(frozen=True)
class BatchResult:
    """Only reconciled folders belong to the downloadable prefix."""

    manifest: Manifest
    folders: tuple[Manifest, ...]
    account_id: str
    telegram_id: int
    generation: int
    selected: tuple[Folder, ...]
    keywords: tuple[str, ...]
    fingerprint: str
    high: int = 0
    error: str = ""
    failed: Folder | None = None
    plugin_pin: PluginPin | None = None
    partial_received: int = 0  # Diagnostic only, never an offset for an automatic retry.


def _digest(value) -> str:
    return sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def _plan(bot_username, catalog, selected, keywords, account_id, telegram_id, generation,
          checkpoint_dir, plugin: BotPlugin):
    limits = plugin.rules.limits
    handle = validate_bot_username(bot_username).casefold()
    selected = tuple(selected)
    words = tuple(k.strip() for k in keywords if k.strip())
    if (not isinstance(catalog, Catalog) or not catalog.folders
            or not isinstance(account_id, str) or not account_id.strip()
            or type(telegram_id) is not int or telegram_id <= 0
            or type(catalog.bot_id) is not int or catalog.bot_id != int(plugin.pin.default_bot_id)
            or type(generation) is not int or generation < 0):
        raise BotError("账号或目录不完整，请重新读取文件夹。")
    if not words:
        raise BotError("请至少填写一个广告关键词。")
    if (not 1 <= len(selected) <= limits.folders or not all(isinstance(f, Folder) for f in selected)
            or len(set(selected)) != len(selected)):
        raise BotError(f"请明确选择 1 至 {limits.folders} 个不重复的文件夹。")
    # A page-local number is not a durable folder ID. Two otherwise identical
    # entries may silently trade positions, even if only one was selected.
    positions = {(f.page, f.number) for f in catalog.folders}

    def label(folder):
        return unicodedata.normalize("NFKC", folder.name).strip().casefold(), folder.count

    labels = Counter(map(label, catalog.folders))
    if (len(positions) != len(catalog.folders)
            or any(f not in catalog.folders or not 1 <= f.page <= limits.pages or f.number < 1
                   or not 1 <= f.count <= limits.batches * (_MAX_WINDOW - 1)
                   or labels[label(f)] != 1 for f in selected)):
        raise BotError("所选目录缺失、为空、超出上限或无法唯一识别，请重新核对。")
    owner = _digest([account_id, telegram_id, catalog.bot_id, plugin.pin.plugin_id])
    # A generation is valid only in its originating dialog. Restoring requires
    # a newly loaded, matching catalog and an explicit user action, not that ID.
    key = _digest([_SCHEMA, owner, plugin.pin.record(), handle, words,
                   [(f.page, f.number, f.name, f.count) for f in catalog.folders],
                   [(f.page, f.number) for f in selected]])
    empty = BatchResult(Manifest(catalog.bot_id, (), 0, ()), (), account_id, telegram_id,
                        generation, selected, words, key, plugin_pin=plugin.pin)
    return empty, Path(checkpoint_dir) / f"traversal-{owner}.sqlite3"


def _append(previous: BatchResult, part: Manifest, high: int) -> BatchResult:
    old = previous.manifest
    by_media = {(item.kind, item.media_id): item for item in old.items}
    for item in part.items:
        by_media.setdefault((item.kind, item.media_id), item)
    combined = Manifest(old.bot_id, tuple(by_media.values()), old.filtered + part.filtered,
                        old.completed + part.completed, old.received + part.received,
                        old.filtered_groups + part.filtered_groups,
                        old.album_members + part.album_members, old.count_only + part.count_only)
    return replace(previous, manifest=combined, folders=previous.folders + (part,), high=high)


# No session, callback, attachment, caption, folder name, filename or keyword
# is stored. The queue must resolve and recheck message identity before use.
def _save(path, previous, part, high):
    # Store each retained message once, in arrival order, so restore applies
    # the same first-occurrence rule as a live scan (including mixed albums).
    rows = [item for item in part.items if item.grouped_id is None]
    rows.extend(part.album_members)
    rows.sort(key=lambda item: item.message_id)
    # Keep the v2 fingerprint and legacy row fields. New date and display
    # suffix hints are optional, never a remote filename or a caption.
    def record_item(item):
        kind = item.kind
        base = (item.message_id, item.grouped_id, item.size, kind, item.media_id, item.caption_digest)
        if kind == "archive":
            base += (item.archive_suffix,)
        if item.message_day or item.media_suffix:
            base += ({"day": item.message_day, "suffix": item.media_suffix},)
        return base

    items = [record_item(item) for item in rows]
    record = [_SCHEMA, high, part.filtered, part.filtered_groups, len(part.album_members), items]
    if part.count_only:
        record.append(part.count_only)
    body = json.dumps(record, separators=(",", ":"))
    key, index = previous.fingerprint, len(previous.folders)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=2)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS traversal(
                scope TEXT, position INTEGER, high INTEGER, body TEXT, digest TEXT,
                PRIMARY KEY(scope, position))""")
            if not index:
                db.execute("DELETE FROM traversal WHERE scope=?", (key,))
            elif db.execute("SELECT count(*), max(high) FROM traversal WHERE scope=?",
                            (key,)).fetchone() != (index, previous.high):
                raise BotError("清单进度已变化，请重新恢复。")
            db.execute("INSERT INTO traversal VALUES(?,?,?,?,?)",
                       (key, index, high, body, _digest([key, index, body])))
    except (sqlite3.Error, OSError):
        raise BotError("清单进度保存失败，已停止，请检查本地数据目录。") from None


def _restore(empty, path):
    result = empty
    try:
        try:
            path.stat()
        except FileNotFoundError:
            return None
        with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True,
                                     timeout=2)) as db:
            for index, high, body, digest in db.execute(
                    "SELECT position, high, body, digest FROM traversal WHERE scope=? ORDER BY position",
                    (empty.fingerprint,)):
                if (index != len(result.folders) or index >= len(empty.selected)
                        or digest != _digest([empty.fingerprint, index, body])):
                    raise ValueError
                folder = empty.selected[index]
                version, bound, filtered, groups, members, rows, *summary = json.loads(body)
                if len(summary) > 1 or (summary and (type(summary[0]) is not int or summary[0] <= 0)):
                    raise ValueError
                count_only = summary[0] if summary else 0
                if (version != _SCHEMA or type(members) is not int or members < 0
                        or type(high) is not int or high <= result.high or bound != high
                        or type(groups) is not int or groups < 0
                        or type(filtered) is not int or not 0 <= filtered <= folder.count
                        or not 0 < len(rows) + filtered + count_only <= folder.count
                        or (count_only and not rows and filtered + count_only != folder.count)):
                    raise ValueError
                cursor, kept = result.high, []
                for row in rows:
                    mid, group, size, kind, media_id, caption, *extra = row
                    archive, day, suffix = "", "", ""
                    if kind == "archive":
                        if (not extra or extra[0] not in ARCHIVE_SUFFIXES
                                or type(size) is not int or not 0 < size < 2 ** 63):
                            raise ValueError
                        archive = extra.pop(0)
                    if extra:
                        if len(extra) != 1 or not isinstance(extra[0], dict) or set(extra[0]) != {"day", "suffix"}:
                            raise ValueError
                        day, suffix = extra[0]["day"], extra[0]["suffix"]
                        if not isinstance(day, str) or (day and not re.fullmatch(r"[0-9]{8}", day)):
                            raise ValueError
                        if day:
                            date.fromisoformat(f"{day[:4]}-{day[4:6]}-{day[6:]}")
                        allowed = {archive} if archive else IMAGE_EXTS | VIDEO_EXTS | ANIM_EXTS
                        if not isinstance(suffix, str) or (suffix and suffix not in allowed):
                            raise ValueError
                    if (type(mid) is not int or not cursor < mid <= high
                            or (group is not None and type(group) is not int)
                            or (size is not None and (type(size) is not int or size <= 0))
                            or kind not in BOT_ITEM_KINDS
                            or not isinstance(caption, str) or len(caption) != 64
                            or any(c not in "0123456789abcdef" for c in caption)
                            or type(media_id) is not int or not media_id):
                        raise ValueError
                    kept.append(Item(folder, mid, group, size, kind, "", media_id, caption,
                                     archive, day, suffix))
                    cursor = mid
                part = _retained_manifest(empty.manifest.bot_id, folder, kept, filtered,
                                          folder.count, groups, count_only)
                if len(part.album_members) != members:
                    raise ValueError
                result = _append(result, part, high)
    except (sqlite3.Error, OSError, TypeError, ValueError, RecursionError):
        raise BotError("清单进度不可用，请核对本地数据或重新扫描。") from None
    return result if result.folders else None


def _legacy_checkpoint(empty, catalog, bot_username, directory):
    """Detect source v2 evidence, never load its unpinned items or high-water mark."""
    if empty.plugin_pin.plugin_id != LEGACY_PLUGIN_ID:
        return False
    old_owner = _digest([empty.account_id, empty.telegram_id, catalog.bot_id])
    path = directory / f"traversal-{old_owner}.sqlite3"
    old_scope = _digest([2, old_owner, validate_bot_username(bot_username).casefold(), empty.keywords,
                         [(f.page, f.number, f.name, f.count) for f in catalog.folders],
                         [(f.page, f.number) for f in empty.selected]])
    try:
        if not _checked_directory(directory) or not _plain_entry(path):
            return False
        # Old traversal databases use rollback journals, not WAL. A read-only
        # hint must not create files, recover a journal, or change old evidence.
        uri = path.absolute().as_uri() + "?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            row = db.execute("SELECT 1 FROM traversal WHERE scope=? AND position=0 LIMIT 1",
                             (old_scope,)).fetchone()
            return row is not None
    except (OSError, sqlite3.Error):
        raise BotError("旧版扫描断点无法安全核对，未接续。可点击「扫描所选」从头重扫。") from None


def restore_batch(*, bot_username, catalog, selected, keywords, account_id, telegram_id,
                  generation, checkpoint_dir, plugin: BotPlugin) -> BatchResult | None:
    """Read only; never contacts Telegram. Caller must supply a fresh catalog."""
    if isinstance(catalog, Catalog) and catalog.bot_id != int(plugin.pin.default_bot_id):
        return None
    empty, path = _plan(bot_username, catalog, selected, keywords, account_id,
                        telegram_id, generation, checkpoint_dir, plugin)
    restored = _restore(empty, path)
    if restored is None and _legacy_checkpoint(empty, catalog, bot_username, path.parent):
        raise BotError("发现旧版扫描断点，无法确认原插件和规则，已保留但未接续。点击「扫描所选」从头重扫。")
    return restored


async def scan_selected(client, bot_username: str, selected: Sequence[Folder],
                        keywords: Sequence[str] | None = None, *, expected_bot_id: int, plugin: BotPlugin,
                        catalog: Catalog, account_id: str, telegram_id: int, generation: int,
                        checkpoint_dir: Path, progress=None, cancelled=None,
                        completed: BatchResult | None = None, on_checkpoint=None,
                        diagnostic=None) -> BatchResult:
    """Scan only an explicit selection. Resume a whole suffix, never a pending click.

    The caller exclusively owns this Bot conversation, pins the GUI generation
    and account, and must treat their change as cancellation. Task cancellation
    propagates; completed checkpoints remain recoverable through restore_batch.
    The cancellation predicate must also be safe on the checkpoint worker.
    """
    budget = ScanBudget(plugin.rules)
    if keywords is None:
        keywords = plugin.rules.default_filters
    result, path = _plan(bot_username, catalog, selected, keywords, account_id, telegram_id,
                         generation, checkpoint_dir, plugin)
    if expected_bot_id != catalog.bot_id:
        raise BotError("Bot 身份已变化，请重新读取目录。")

    def check():
        if cancelled and cancelled():
            raise BotError("已停止扫描。")

    if completed is not None:
        if (not isinstance(completed, BatchResult) or completed.generation != generation
                or completed.fingerprint != result.fingerprint):
            raise BotError("账号、目录或筛选条件变化，请重新恢复清单。")
        # Re-read the durable prefix, never accept arbitrary items from a caller.
        def read_checkpoint():
            check()  # Login or cancellation can change while waiting for a worker.
            return _restore(result, path)

        check()
        # A cancelled scan must not release its account while SQLite is still
        # open. Cancel queued work, but drain a worker that already started.
        saved = await finish_file_write(read_checkpoint)
        check()
        if (not saved or saved.high != completed.high
                or len(saved.folders) != len(completed.folders)):
            raise BotError("清单进度已变化，请重新恢复。")
        if len(saved.folders) == len(saved.selected):
            raise BotError("所选目录已全部核实，不需要继续扫描。")
        result = saved

    def report(text):
        if progress:
            progress(f"文件夹 {position}/{len(result.selected)} · {text}")

    def note(event="批次通过", *, error=None):
        # Only local labels and counters belong in the account's daily log.
        # Never forward status text, raw exceptions, folder names or messages.
        if diagnostic is None:
            return
        phase = trial.phase if trial else "核对账号"
        sent = trial.received if trial else 0
        batch = f" 批次={trial.batch_number}" if trial and trial.batch_number else ""
        reason = ""
        if isinstance(error, _ScanStop):
            reason = f" 来源={error.source} 类别={error.category}"
            if error.word:
                reason += f" 触发词={error.word}"
            if error.message_id is not None:
                reason += f" 消息={error.message_id}"
        elif error is not None:
            reason = " 来源=扫描流程 类别=其他检查"
        try:
            diagnostic(f"[Bot] {event} 目录={position}/{len(result.selected)}{batch}"
                       f" 阶段={phase} 已核实={sent}/{folder.count}{reason}")
        except Exception:
            pass  # Diagnostics must not interfere with a scan or checkpoint.

    words = tuple(k.casefold() for k in result.keywords)
    previous_terminal = None
    start = len(result.folders)
    for position, folder in enumerate(result.selected[start:], start + 1):
        trial = None
        try:
            check()
            budget.check()
            me = await budget.run(_rpc(client.get_me()))
            if getattr(me, "id", None) != telegram_id:
                raise BotError("Telegram 账号已变化，请重新读取目录。")
            check()
            bot = await budget.run(resolve_bot(client, bot_username, expected_bot_id, plugin))
            check()
            trial = _Trial(client, bot, report, cancelled, words, plugin=plugin, budget=budget)
            trial.high = result.high
            note("开始扫描")
            part, terminal = await budget.run(_scan_folder(
                trial, folder, catalog, previous_terminal=previous_terminal, on_batch=note))
            trial.phase = "保存进度"
            await finish_file_write(_save, path, result, part, trial.high)
            result = _append(result, part, trial.high)
            note(f"目录已核实 过滤媒体={part.filtered} 保留={len(part.items)}")
            if on_checkpoint:
                on_checkpoint(result)
            if terminal is None and position < len(result.selected):
                note("停止 来源=按钮回执 类别=未识别")
                return replace(result, error="本目录已核实，但按钮回执未识别，未继续下一目录。",
                               failed=result.selected[position])
            previous_terminal = terminal
        except BotError as exc:
            note("停止", error=exc)
            received = trial.received if trial else 0
            detail = f"已核实 {received}/{folder.count} 条，" if received else ""
            return replace(result, failed=folder, partial_received=received,
                           error=f"第 {position} 个所选目录：{detail}{exc}")
    return result
