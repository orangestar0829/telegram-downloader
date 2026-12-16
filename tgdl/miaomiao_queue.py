"""Explicit, account-scoped manual downloads of a reviewed Bot manifest.

A Bot is not a monitored channel: private message IDs are local to the login.
Keep a separate journal, but share the manual claim, publication and retry
machinery. The journal is NOT permission to start work on a later launch.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, replace
import hashlib
import json
from datetime import date
from pathlib import Path
import re
import shutil
import sqlite3
import time

from telethon import types as tl
from telethon.errors import FloodPremiumWaitError, FloodWaitError

from tgdl.bot_plugins import LEGACY_PLUGIN_ID, PluginPin
from tgdl.bot_rules import PluginError
from tgdl.cache_budget import CacheBusy, GIB, MIN_FREE_BYTES
from tgdl.disk_probe import finish_file_write, read_disk, read_ssd
from tgdl.downloader import (
    ANIM_EXTS, IMAGE_EXTS, VIDEO_EXTS, DownloadStats, _claimed_manual_file,
    _download_with_retry, _media_variant, _unsafe_download_root, manual_history_scope,
)
from tgdl.history import DownloadHistory
from tgdl.manual_queue import (
    DestinationBudget, DestinationSpaceBusy, OrdinaryAdmission, OrdinaryBatch, OrdinaryPaused,
)
from tgdl.miaomiao_bot import (
    ARCHIVE_SUFFIXES, BOT_ITEM_KINDS, BotError, Folder, Item, Manifest, _check_prompt,
    _has_paid_request, _is_manifest_ad, _restricted, _rpc, _text, item_from_message, resolve_bot,
    validate_bot_username,
)
from tgdl.miaomiao_preferences import BotPreferences
from tgdl.paths import data_dir
from tgdl.temp_cleanup import is_link_or_reparse_point


@dataclass(frozen=True)
class DownloadTicket:
    manifest: Manifest
    selected_items: tuple[Item, ...]
    account_id: str
    user_id: int
    bot_username: str
    keywords: tuple[str, ...]
    output_dir: Path
    digest: str
    plugin_pin: PluginPin


@dataclass(frozen=True)
class DownloadReport:
    downloaded: int
    skipped: int
    failed: int
    remaining: int
    error: str = ""


def _digest(value):
    return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def _positive(value):
    return type(value) is int and 0 < value < 2 ** 63


def _valid_day(day):
    if not isinstance(day, str):
        return False
    if not day:
        return True  # A legacy row is enriched before the queue accepts it.
    if not re.fullmatch(r"[0-9]{8}", day):
        return False
    try:
        date.fromisoformat(f"{day[:4]}-{day[4:6]}-{day[6:]}")
    except ValueError:
        return False
    return True


def prepare_download(manifest, selected_items, *, account_id, user_id, bot_username,
                     keywords, output_dir, plugin_pin) -> DownloadTicket:
    """Freeze exactly what Tk will ask the user to approve; no enqueue or I/O."""
    handle = validate_bot_username(bot_username)
    selected = tuple(selected_items)
    output = Path(output_dir)
    words = tuple(keywords)
    if (not isinstance(manifest, Manifest) or not isinstance(manifest.items, tuple)
            or not isinstance(plugin_pin, PluginPin) or int(plugin_pin.default_bot_id) != manifest.bot_id
            or not isinstance(manifest.completed, tuple) or not selected
            or not _positive(user_id) or not _positive(manifest.bot_id)
            or not account_id or not output.is_absolute() or not any(w.strip() for w in words)):
        raise BotError("请核对当前账号、目录和清单，至少选择一个文件。")
    known = set(manifest.items)
    if (not known.issuperset(selected)
            or len({i.message_id for i in selected}) != len(selected)
            or len({(i.kind, i.media_id) for i in selected}) != len(selected)
            or any(i.folder not in manifest.completed or not _positive(i.folder.page)
                   or not _positive(i.folder.number) or not _positive(i.message_id)
                   or not _positive(i.media_id) or not _positive(i.size)
                   or not _valid_day(i.message_day) or i.kind not in BOT_ITEM_KINDS
                   or (i.archive_suffix not in ARCHIVE_SUFFIXES if i.kind == "archive"
                       else bool(i.archive_suffix)) for i in selected)):
        raise BotError("清单中有重复、未完成、大小未知或未经确认的项目，请重新核对。")
    # Include every original album member, even if its payload also appeared
    # in a different folder. Without provenance a fresh review is required.
    grouped = {i.grouped_id for i in selected if i.grouped_id is not None}
    if grouped:
        members = manifest.album_members
        counts = Counter(i.grouped_id for i in members) if isinstance(members, tuple) else {}
        if (not isinstance(members, tuple)
                or len({i.message_id for i in members}) != len(members)
                or any(i.grouped_id is None or i.folder not in manifest.completed
                       or not _positive(i.message_id) or not _positive(i.media_id)
                       or not re.fullmatch("[0-9a-f]{64}", i.caption_digest) for i in members)
                or not set(members).issuperset(i for i in manifest.items if i.grouped_id in grouped)
                or any(counts[group] < 2 for group in grouped)):
            raise BotError("相册成员核对信息不完整，请重新生成清单。")
    digest = _digest([asdict(manifest), [i.message_id for i in selected],
                      account_id, user_id, handle, words, str(output), plugin_pin.record()])
    return DownloadTicket(manifest, selected, account_id, user_id, handle, words, output, digest, plugin_pin)


SOURCE_KEY = LEGACY_PLUGIN_ID


def _identity(ticket, *parts):
    """Preserve the original journal and frozen-name keys only for the legacy source."""
    scope = [] if ticket.plugin_pin.plugin_id == SOURCE_KEY else [ticket.plugin_pin.plugin_id]
    return _digest(scope + list(parts))


def naming_hints(ticket):
    """Capture source-scoped identity and the verified Bot message day at consent."""
    return tuple((_identity(ticket, ticket.user_id, ticket.manifest.bot_id, i.kind, i.media_id),
                  f"{i.message_day}_{i.media_id}" if i.message_day else None)
                 for i in ticket.selected_items)


def pack_ticket(ticket):
    """Persist only the validated attachment coordinates, not raw Bot text or remote names."""
    def folder(f):
        return [f.page, f.number, f.count]

    def item(i):
        return [folder(i.folder), i.message_id, i.grouped_id, i.size, i.kind,
                i.media_id, i.caption_digest, i.archive_suffix, i.message_day, i.media_suffix]

    m = ticket.manifest
    return {
        "version": 2, "plugin": ticket.plugin_pin.record(),
        "bot_id": m.bot_id, "bot_username": ticket.bot_username,
        "user_id": ticket.user_id, "output_dir": str(ticket.output_dir),
        "completed": [folder(f) for f in m.completed], "keywords": list(ticket.keywords),
        "items": [item(i) for i in m.items], "album_members": [item(i) for i in m.album_members],
        "selection": [i.message_id for i in ticket.selected_items],
        "received": m.received, "filtered": m.filtered, "filtered_groups": m.filtered_groups,
        "count_only": m.count_only,
    }


def unpack_ticket(batch):
    def folder(row):
        p, n, count = row
        if not all(_positive(v) for v in (p, n, count)):
            raise ValueError
        return Folder(n, "", count, p)

    def item(row):
        f, mid, group, size, kind, ident, caption, suffix, day, media_suffix = row
        if not _valid_day(day):
            raise ValueError
        if not isinstance(caption, str) or not re.fullmatch(r"[a-f0-9]{64}", caption):
            raise ValueError
        allowed = ARCHIVE_SUFFIXES if kind == "archive" else IMAGE_EXTS | VIDEO_EXTS | ANIM_EXTS
        if not isinstance(media_suffix, str) or (media_suffix and media_suffix not in allowed):
            raise ValueError
        return Item(folder(f), mid, group, size, kind, "", ident, caption, suffix, day, media_suffix)

    d = batch.payload
    try:
        if type(d["version"]) is int and d["version"] == 1:
            raise PluginError("该旧待办尚未绑定插件，请重新生成并确认清单。")
        if type(d["version"]) is not int or d["version"] != 2 or batch.source != SOURCE_KEY:
            raise ValueError
        rows = tuple(map(item, d["items"]))
        by_id = {i.message_id: i for i in rows}
        selected = tuple(by_id[mid] for mid in d["selection"])
        if len(selected) != batch.count or len(by_id) != len(rows):
            raise ValueError
        m = Manifest(d["bot_id"], rows, d["filtered"], tuple(map(folder, d["completed"])),
                     d["received"], d["filtered_groups"], tuple(map(item, d["album_members"])),
                     d["count_only"])
        return prepare_download(m, selected, account_id=batch.account, user_id=d["user_id"],
                                bot_username=d["bot_username"], keywords=d["keywords"],
                                output_dir=d["output_dir"], plugin_pin=PluginPin.parse(d["plugin"]))
    except PluginError:
        raise
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise BotError("下载待办已损坏，请重新生成清单。") from exc


def _basename(message, item):
    day = message.date.strftime("%Y%m%d") if getattr(message, "date", None) is not None else ""
    if not re.fullmatch(r"[0-9]{8}", day) or (item.message_day and day != item.message_day):
        raise BotError("消息日期缺失或已变化，请重新生成清单。")
    return f"{day}_{item.media_id}"


class _Journal(DownloadHistory):
    """One unique item per media. Completion is the native downloaded_media row.

    No second status write after publication: an interrupted GUI or subsequent
    CD2 deletion cannot turn a committed file back into a pending one.
    """

    def __init__(self, ticket):
        scope = _identity(ticket, ticket.account_id, ticket.user_id, ticket.manifest.bot_id)
        path = data_dir() / "miaomiao" / f"downloads-{scope}.sqlite3"
        if is_link_or_reparse_point(path.parent) or is_link_or_reparse_point(path):
            raise BotError("清单下载记录目录不安全，请检查。")
        super().__init__(path)

    def enqueue(self, ticket):
        with self._lock, self._connection as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS bot_queue (
                kind TEXT NOT NULL, media_id INTEGER NOT NULL, message_id INTEGER NOT NULL UNIQUE,
                size INTEGER NOT NULL, ticket TEXT NOT NULL, PRIMARY KEY(kind, media_id))""")
            for item in ticket.selected_items:
                row = db.execute("SELECT message_id, size FROM bot_queue WHERE kind=? AND media_id=?",
                                 (item.kind, item.media_id)).fetchone()
                if row is None:
                    db.execute("INSERT INTO bot_queue VALUES (?,?,?,?,?)",
                               (item.kind, item.media_id, item.message_id, item.size, ticket.digest))
                elif row[1] != item.size:
                    raise BotError("同一媒体的大小发生变化，请重新生成清单。")
                elif row[0] != item.message_id:
                    # The Bot may resend the same file under a new message ID.
                    # Never move a saved, claimed or ambiguously published entry.
                    key = ticket.manifest.bot_id, row[0]
                    if self.contains(*key):
                        continue
                    if self._has_live_claim_locked(*key, time.time()) or self._publication_intent_locked(*key):
                        raise BotError("有未核实的旧下载，请先核对原清单。")
                    db.execute("UPDATE bot_queue SET message_id=?, ticket=? WHERE message_id=?",
                               (item.message_id, ticket.digest, row[0]))

    def saved(self, bot_id, item):
        with self._lock:
            row = self._connection.execute(
                "SELECT message_id FROM bot_queue WHERE kind=? AND media_id=?",
                (item.kind, item.media_id),
            ).fetchone()
            if row and self.contains(bot_id, row[0]):
                return True
            if not row or row[0] != item.message_id:
                raise BotError("清单已更新，请重新确认。")
            return False


class _Deferred(OrdinaryPaused, BotError):
    """A Bot download pause; preserve the source error contract as well."""


def _destination(root, bot_id, item, check_space=True):
    if _unsafe_download_root(root):
        raise BotError("请检查下载目录，不允许链接或重解析点。")
    root.mkdir(parents=True, exist_ok=True)
    dest = root
    # No remote label, caption, filename or free-form extension enters a path.
    leaf = {"photo": "photos", "archive": "archives"}.get(item.kind, "videos")
    for part in ("Bot", str(bot_id), f"{item.folder.page}-{item.folder.number}", leaf):
        dest /= part
        if is_link_or_reparse_point(dest):
            raise BotError("下载子目录包含链接或重解析点，已停止。")
        dest.mkdir(exist_ok=True)
    if check_space and shutil.disk_usage(dest).free < MIN_FREE_BYTES + item.size:
        raise _Deferred(f"下载后可用空间将低于 {MIN_FREE_BYTES // GIB} GiB，已暂停，请腾出空间再确认。")
    return dest


def _verify(msg, bot_id, item, words, rules):
    if (not isinstance(msg, tl.Message) or not isinstance(msg.peer_id, tl.PeerUser)
            or msg.peer_id.user_id != bot_id or msg.sender_id != bot_id or msg.out
            or msg.id != item.message_id or msg.reply_markup):
        raise BotError("媒体已失效或消息来源不符，请重新生成清单。")
    if _restricted(msg):
        raise BotError("Bot 消息访问受限，已停止。")
    if _has_paid_request(msg):
        raise BotError("Bot 请求付费，已停止。")
    _check_prompt(_text(msg), caption=True, source="下载前核对", message_id=msg.id)
    current = item_from_message(item.folder, msg)
    if (current is None or (current.kind, current.media_id, current.size, current.grouped_id)
            != (item.kind, item.media_id, item.size, item.grouped_id)
            or (item.message_day and current.message_day != item.message_day)
            or current.archive_suffix != item.archive_suffix
            or (item.media_suffix and current.media_suffix != item.media_suffix)
            or current.caption_digest != item.caption_digest
            or _is_manifest_ad(msg, words, rules)):
        raise BotError("媒体或广告标记已变化，请重新生成清单。")
    if current.kind != "archive":
        _, suffix = _media_variant(msg)
        if not suffix or suffix.lower() not in IMAGE_EXTS | VIDEO_EXTS | ANIM_EXTS:
            raise BotError("不是允许的图片或视频扩展名，已停止。")


async def _fetch(client, bot, ticket, item, rules):
    if item.grouped_id is None:
        message = await _rpc(client.get_messages(bot, ids=item.message_id))
        _verify(message, bot.id, item, ticket.keywords, rules)
        return message
    # A new sponsor caption on a different member invalidates this album too.
    album = [i for i in ticket.manifest.album_members if i.grouped_id == item.grouped_id]
    messages = await _rpc(client.get_messages(bot, ids=[i.message_id for i in album]))
    if not messages or len(messages) != len(album):
        raise BotError("相册消息缺失，请重新生成清单。")
    for expected, message in zip(album, messages):
        _verify(message, bot.id, expected, ticket.keywords, rules)
    return messages[album.index(item)]


async def fill_legacy_dates(client, ticket, *, check, plugin):
    """Read only the pinned original IDs needed to turn old rows into explicit consent."""
    if plugin.pin != ticket.plugin_pin:
        raise PluginError("插件与确认时不符，请重新读取。")
    missing = {item.message_id: item for item in ticket.selected_items if not item.message_day}
    if not missing:
        return ticket
    check()
    bot = await resolve_bot(client, ticket.bot_username, ticket.manifest.bot_id, plugin)
    check()
    groups = {item.grouped_id for item in missing.values() if item.grouped_id is not None}
    evidence = dict(missing)
    for member in ticket.manifest.album_members:
        if member.grouped_id in groups:
            evidence[member.message_id] = member
    identities = sorted(evidence)
    refreshed = {}
    for offset in range(0, len(identities), 64):
        ids = identities[offset:offset + 64]
        check()
        rows = await _rpc(client.get_messages(bot, ids=ids))
        check()
        if not rows or len(rows) != len(ids):
            raise BotError("旧清单消息无法完整回读，未加入下载队列。")
        for mid, row in zip(ids, rows):
            expected = evidence[mid]
            _verify(row, bot.id, expected, ticket.keywords, plugin.rules)
            if mid in missing:
                item = item_from_message(expected.folder, row)
                if not item.message_day:
                    raise BotError("旧清单消息日期不可验证，未加入下载队列。")
                refreshed[mid] = replace(expected, message_day=item.message_day, media_suffix=item.media_suffix)
    def update(rows):
        return tuple(refreshed.get(row.message_id, row) for row in rows)
    return prepare_download(
        replace(ticket.manifest, items=update(ticket.manifest.items), album_members=update(ticket.manifest.album_members)),
        update(ticket.selected_items), account_id=ticket.account_id, user_id=ticket.user_id,
        bot_username=ticket.bot_username, keywords=ticket.keywords, output_dir=ticket.output_dir, plugin_pin=ticket.plugin_pin,
    )


async def _one(client, settings, ticket, bot, ledger, item, slots, check, progress, on_progress, *,
               check_plugin, on_saved=None, freeze_name=None, volumes=None, progress_label="Bot"):
    account = ticket.account_id
    key = bot.id, item.message_id
    slot_key = (0, item.media_id)
    stats = DownloadStats()
    attempts = 0
    permit = OrdinaryAdmission(slots, account, settings.media_concurrency, slot_key, check,
                               volumes=volumes, progress=progress)

    async def refetch():
        check(permit.started)
        package = await check_plugin()
        check(permit.started)
        message = await _fetch(client, bot, ticket, item, package.rules)
        check(permit.started)
        return message

    async def recheck(cache):
        nonlocal attempts
        check(permit.started)
        permit.workers()
        if getattr(await _rpc(client.get_me()), "id", None) != ticket.user_id:
            raise BotError("登录身份已变化，请重新生成清单。")
        if cache is not None or attempts:
            await refetch()  # Includes unselected and deduplicated album members.
        if cache is not None:
            space = await read_ssd(shutil.disk_usage, cache.root)
            if space.free < MIN_FREE_BYTES + item.size:
                raise _Deferred("SSD 缓存空间不足，请腾出空间再确认。")
        await read_disk(_destination, ticket.output_dir, bot.id, item, path=ticket.output_dir)
        check(permit.started)
        permit.workers()
        await check_plugin()
        check(permit.started)
        attempts += 1
        permit.attempt_started = False

    @asynccontextmanager
    async def admit(cache):
        dest = await read_disk(_destination, ticket.output_dir, bot.id, item, False, path=ticket.output_dir)
        async with permit.hold(dest, item.size, cache, recheck=lambda: recheck(cache)) as current:
            yield current

    async def transfer(**claim):
        # A second reviewed run may have rebound an unclaimed, re-sent item.
        if await finish_file_write(ledger.saved, bot.id, item):
            return
        if await finish_file_write(ledger.publication_intent, *key) is not None:
            recovered = await finish_file_write(
                ledger.recover_claimed_realtime_media, account, *key, token=claim["claim_token"],
            )
            if not recovered:
                raise BotError("上次保存结果不明确，请核对文件，未重新下载。")
            claim["on_claim_committed"]()
            return

        if getattr(await _rpc(client.get_me()), "id", None) != ticket.user_id:
            raise BotError("登录身份已变化，请重新生成清单。")
        message = await refetch()
        dest = await read_disk(_destination, ticket.output_dir, bot.id, item, False, path=ticket.output_dir)
        check()
        base = _basename(message, item) if freeze_name is not None else f"{item.kind}_{item.media_id}"
        if freeze_name is not None:
            base = await freeze_name(base)
        # Never adopt an arbitrary pre-existing file by name or size. The
        # native publisher has an exclusive no-clobber and verified intent.
        await _download_with_retry(
            client, message, dest, base, stats,
            skip_existing=False, retries=settings.media_retries,
            chunk_concurrency=settings.chunk_concurrency, history=ledger, peer_id=bot.id,
            temp_download_dir=settings.temp_download_dir, on_progress=on_progress,
            on_saved=on_saved, refresh_message=refetch, progress_source=progress_label, manual_admission=admit, **claim,
        )

    await permit.wait()
    await permit.watch(_claimed_manual_file(ledger, account, key, stats, transfer, permit.begin))
    if not await finish_file_write(ledger.saved, bot.id, item):
        raise BotError("文件未能确认保存，或仍有下载在处理，请稍后重试。")
    return bool(stats.saved)


async def download_confirmed(client, settings, ticket, *, account_id, slots, cancelled=None, interrupted=None,
                             progress=None, on_progress=None, on_saved=None, queue=None, batch=None,
                             volumes=None):
    """Consume a reviewed Bot snapshot; the application owns scheduling and persistence."""
    expected_user = getattr(ticket, "user_id", None)

    def check(started=False):
        if (interrupted and interrupted()) or (not started and cancelled and cancelled()):
            raise asyncio.CancelledError
        if getattr(client, "_self_id", expected_user) != expected_user:
            raise BotError("登录身份已变化，请重新生成清单。")

    check()
    if (not isinstance(ticket, DownloadTicket) or ticket != prepare_download(
            ticket.manifest, ticket.selected_items, account_id=account_id, user_id=ticket.user_id,
            bot_username=ticket.bot_username, keywords=ticket.keywords, output_dir=settings.download_dir, plugin_pin=ticket.plugin_pin,
    )):
        raise BotError("账号、清单或下载位置已变化，请重新确认。")
    prefs = BotPreferences(data_dir(), account_id)

    async def check_plugin():
        try:
            return await finish_file_write(prefs.require, ticket.plugin_pin)
        except (PluginError, OSError) as exc:
            raise _Deferred("插件版本不可用、已变更或已停用，待办已暂停。") from exc

    plugin = await check_plugin()
    check()
    me = await _rpc(client.get_me())
    check()
    if getattr(me, "id", None) != ticket.user_id:
        raise BotError("登录身份已变化，请重新生成清单。")
    bot = await resolve_bot(client, ticket.bot_username, ticket.manifest.bot_id, plugin)
    check()
    durable = queue is not None and batch is not None
    if not durable:
        queue = batch = None
    counts = await OrdinaryBatch.load(len(ticket.selected_items), queue, batch)
    error = ""
    if durable and volumes is None:
        volumes = DestinationBudget()
    try:
        async with manual_history_scope(lambda: _Journal(ticket), offload=True) as ledger:
            check()
            await finish_file_write(ledger.enqueue, ticket)

            async def download(position, freeze_name):
                await check_plugin()
                check()
                item = ticket.selected_items[position]
                if await finish_file_write(ledger.saved, bot.id, item):
                    return False
                return await _one(
                    client, settings, ticket, bot, ledger, item, slots, check, progress, on_progress,
                    check_plugin=check_plugin, on_saved=on_saved, freeze_name=freeze_name, volumes=volumes,
                    progress_label=batch.display if durable else "Bot",
                )

            await counts.run(
                download, check=check, slots=slots, account=account_id, fallback=settings.media_concurrency,
                stopped=lambda: bool((cancelled and cancelled()) or (interrupted and interrupted())),
                queue=queue, batch=batch, progress=progress,
            )
    except (OrdinaryPaused, CacheBusy, DestinationSpaceBusy) as exc:
        return DownloadReport(counts.downloaded, counts.skipped, 0, counts.remaining, str(exc))
    except BotError as exc:
        error = str(exc)
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        error = f"Telegram 限流，请至少等待 {exc.seconds} 秒后再试。"
    except (OSError, sqlite3.Error):
        error = "清单下载记录无法安全读写，已停止，请检查目录和剩余空间。"
    except Exception:
        error = "清单下载未完成，请检查账号、连接及下载目录。"
    return DownloadReport(counts.downloaded, counts.skipped, int(bool(error)), counts.remaining, error)
