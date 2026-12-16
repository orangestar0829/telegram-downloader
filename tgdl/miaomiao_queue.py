"""Explicit, account-scoped manual downloads of a reviewed 妙妙屋 manifest.

A Bot is not a monitored channel: private message IDs are local to the login.
Keep a separate journal, but share the manual claim, publication and retry
machinery. The journal is NOT permission to start work on a later launch.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import re
import shutil
import sqlite3
import time

from telethon import types as tl
from telethon.errors import FloodPremiumWaitError, FloodWaitError

from tgdl.cache_budget import CacheBusy, GIB, MIN_FREE_BYTES
from tgdl.disk_probe import finish_file_write, read_disk, read_ssd
from tgdl.downloader import (
    ANIM_EXTS, IMAGE_EXTS, VIDEO_EXTS, DownloadStats, _claimed_manual_file,
    _download_with_retry, _media_variant, _unsafe_download_root, manual_history_scope,
)
from tgdl.history import DownloadHistory
from tgdl.miaomiao_bot import (
    ARCHIVE_SUFFIXES, BOT_ITEM_KINDS, BotError, Item, Manifest, _check_prompt,
    _has_paid_request, _is_manifest_ad, _rpc, _text, item_from_message, resolve_bot,
    validate_bot_username,
)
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


def prepare_download(manifest, selected_items, *, account_id, user_id, bot_username,
                     keywords, output_dir) -> DownloadTicket:
    """Freeze exactly what Tk will ask the user to approve; no enqueue or I/O."""
    handle = validate_bot_username(bot_username)
    selected = tuple(selected_items)
    output = Path(output_dir)
    words = tuple(keywords)
    if (not isinstance(manifest, Manifest) or not isinstance(manifest.items, tuple)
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
                   or i.kind not in BOT_ITEM_KINDS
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
                      account_id, user_id, handle, words, str(output)])
    return DownloadTicket(manifest, selected, account_id, user_id, handle, words, output, digest)


class _Journal(DownloadHistory):
    """One unique item per media. Completion is the native downloaded_media row.

    No second status write after publication: an interrupted GUI or subsequent
    CD2 deletion cannot turn a committed file back into a pending one.
    """

    def __init__(self, ticket):
        scope = _digest([ticket.account_id, ticket.user_id, ticket.manifest.bot_id])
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


class _Deferred(BotError):
    """An admission pause, not a failed transfer."""


def _destination(root, bot_id, item, check_space=True):
    if _unsafe_download_root(root):
        raise BotError("请检查下载目录，不允许链接或重解析点。")
    root.mkdir(parents=True, exist_ok=True)
    dest = root
    # No remote label, caption, filename or free-form extension enters a path.
    leaf = {"photo": "photos", "archive": "archives"}.get(item.kind, "videos")
    for part in ("妙妙屋", str(bot_id), f"{item.folder.page}-{item.folder.number}", leaf):
        dest /= part
        if is_link_or_reparse_point(dest):
            raise BotError("下载子目录包含链接或重解析点，已停止。")
        dest.mkdir(exist_ok=True)
    if check_space and shutil.disk_usage(dest).free < MIN_FREE_BYTES + item.size:
        raise _Deferred(f"下载后可用空间将低于 {MIN_FREE_BYTES // GIB} GiB，已暂停，请腾出空间再确认。")
    return dest


def _verify(msg, bot_id, item, words):
    if (not isinstance(msg, tl.Message) or not isinstance(msg.peer_id, tl.PeerUser)
            or msg.peer_id.user_id != bot_id or msg.sender_id != bot_id or msg.out
            or msg.id != item.message_id or msg.reply_markup):
        raise BotError("媒体已失效或消息来源不符，请重新生成清单。")
    if _has_paid_request(msg):
        raise BotError("Bot 请求付费，已停止。")
    _check_prompt(_text(msg), caption=True, source="下载前核对", message_id=msg.id)
    current = item_from_message(item.folder, msg)
    if (current is None or (current.kind, current.media_id, current.size, current.grouped_id)
            != (item.kind, item.media_id, item.size, item.grouped_id)
            or current.archive_suffix != item.archive_suffix
            or current.caption_digest != item.caption_digest
            or _is_manifest_ad(msg, words)):
        raise BotError("媒体或广告标记已变化，请重新生成清单。")
    if current.kind != "archive":
        _, suffix = _media_variant(msg)
        if not suffix or suffix.lower() not in IMAGE_EXTS | VIDEO_EXTS | ANIM_EXTS:
            raise BotError("不是允许的图片或视频扩展名，已停止。")


async def _fetch(client, bot, ticket, item):
    if item.grouped_id is None:
        message = await _rpc(client.get_messages(bot, ids=item.message_id))
        _verify(message, bot.id, item, ticket.keywords)
        return message
    # A new sponsor caption on a different member invalidates this album too.
    album = [i for i in ticket.manifest.album_members if i.grouped_id == item.grouped_id]
    messages = await _rpc(client.get_messages(bot, ids=[i.message_id for i in album]))
    if not messages or len(messages) != len(album):
        raise BotError("相册消息缺失，请重新生成清单。")
    for expected, message in zip(album, messages):
        _verify(message, bot.id, expected, ticket.keywords)
    return messages[album.index(item)]


async def _one(client, settings, ticket, bot, ledger, item, slots, check, progress, on_progress):
    account = ticket.account_id
    key = bot.id, item.message_id
    slot_key = (0, item.media_id)
    stats = DownloadStats()
    token = None
    started = attempt_started = False
    attempts = 0

    def workers():
        limit = slots.account_limit(account, settings.media_concurrency)
        if not slots.ordinary_capacity(account, limit):
            raise _Deferred("没有可用的普通下载名额，已保留清单，未占用实时名额。")
        return limit

    def permit_network():
        nonlocal started, attempt_started
        check(started)
        if not attempt_started:
            if not slots.begin_manual_transport(token, account, workers(), file_key=slot_key):
                raise _Deferred("普通下载名额已变化，已暂停，请稍后重新确认。")
            started = attempt_started = True

    async def refetch():
        check(started)
        message = await _fetch(client, bot, ticket, item)
        check(started)
        return message

    async def recheck(cache):
        nonlocal attempts, attempt_started
        # The native budget is charged but no bytes have been preallocated
        # yet. Recheck the physical floor once per attempt, never per chunk.
        check(started)
        workers()
        if getattr(await _rpc(client.get_me()), "id", None) != ticket.user_id:
            raise BotError("登录身份已变化，请重新生成清单。")
        if cache is not None or attempts:
            await refetch()  # Includes unselected and deduplicated album members.
        if cache is not None:
            space = await read_ssd(shutil.disk_usage, cache.root)
            if space.free < MIN_FREE_BYTES + item.size:
                raise _Deferred("SSD 缓存空间不足，请腾出空间再确认。")
        await read_disk(_destination, ticket.output_dir, bot.id, item, path=ticket.output_dir)
        check(started)
        workers()
        attempts += 1
        attempt_started = False

    @asynccontextmanager
    async def admit(cache):
        nonlocal token
        await recheck(cache)
        token = slots.acquire(account, workers(), file_key=slot_key)
        if token is None:
            raise _Deferred("普通名额已被占用，未开始新文件，请稍后重新确认。")
        try:
            yield lambda: recheck(cache)
        finally:
            slots.release(token)
            token = None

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
        # Never adopt an arbitrary pre-existing file by name or size. The
        # native publisher has an exclusive no-clobber and verified intent.
        await _download_with_retry(
            client, message, dest, f"{item.kind}_{item.media_id}", stats,
            skip_existing=False, retries=settings.media_retries,
            chunk_concurrency=settings.chunk_concurrency, history=ledger, peer_id=bot.id,
            temp_download_dir=settings.temp_download_dir, on_progress=on_progress,
            refresh_message=refetch, progress_source="妙妙屋", manual_admission=admit, **claim,
        )

    # Wait for potential capacity without borrowing a lane or occupying SSD.
    # The actual token is acquired only after all later admission checks.
    if not slots.available(account, workers(), file_key=slot_key):
        if progress:
            progress("正在等待普通下载名额，不占用实时名额。")
        while not slots.available(account, workers(), file_key=slot_key):
            check()
            await asyncio.sleep(0.2)
    job = asyncio.create_task(_claimed_manual_file(ledger, account, key, stats, transfer, permit_network))
    try:
        while not job.done():
            await asyncio.wait({job}, timeout=0.2)
            if not job.done():
                # Also interrupt a blocked cache probe or RPC before dispatch.
                check(started)
        job.result()
    finally:
        if not job.done():
            job.cancel()
        await asyncio.gather(job, return_exceptions=True)
    if not await finish_file_write(ledger.saved, bot.id, item):
        raise BotError("文件未能确认保存，或仍有下载在处理，请稍后重试。")
    return bool(stats.saved)


async def download_confirmed(client, settings, ticket, *, account_id, slots, cancelled=None, interrupted=None,
                             progress=None, on_progress=None) -> DownloadReport:
    """Called only by the affirmative confirmation branch of the pinned GUI job."""
    def check(started=False):
        if (interrupted and interrupted()) or (not started and cancelled and cancelled()):
            raise asyncio.CancelledError

    check()
    if (not isinstance(ticket, DownloadTicket) or ticket != prepare_download(
            ticket.manifest, ticket.selected_items, account_id=account_id, user_id=ticket.user_id,
            bot_username=ticket.bot_username, keywords=ticket.keywords, output_dir=settings.download_dir,
    )):
        raise BotError("账号、清单或下载位置已变化，请重新确认。")
    me = await _rpc(client.get_me())
    check()
    if getattr(me, "id", None) != ticket.user_id:
        raise BotError("登录身份已变化，请重新生成清单。")
    bot = await resolve_bot(client, ticket.bot_username, ticket.manifest.bot_id)
    check()
    total = len(ticket.selected_items)
    downloaded = skipped = 0
    error = ""
    try:
        async with manual_history_scope(lambda: _Journal(ticket), offload=True) as ledger:
            check()
            await finish_file_write(ledger.enqueue, ticket)
            for index, item in enumerate(ticket.selected_items, 1):
                check()
                if await finish_file_write(ledger.saved, bot.id, item):
                    skipped += 1
                    continue
                if progress:
                    progress(f"按清单下载 {index}/{total}，已保存 {downloaded}，已跳过 {skipped}")
                if await _one(client, settings, ticket, bot, ledger, item, slots, check,
                              progress, on_progress):
                    downloaded += 1
                else:
                    skipped += 1
    except (_Deferred, CacheBusy) as exc:
        return DownloadReport(downloaded, skipped, 0, total - downloaded - skipped, str(exc))
    except BotError as exc:
        error = str(exc)
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        error = f"Telegram 限流，请至少等待 {exc.seconds} 秒后再试。"
    except (OSError, sqlite3.Error):
        error = "文件或下载记录无法安全读写，已停止，请检查目录和剩余空间。"
    except Exception:
        error = "清单下载未完成，请检查账号、连接及下载目录。"
    return DownloadReport(downloaded, skipped, int(bool(error)), total - downloaded - skipped, error)
