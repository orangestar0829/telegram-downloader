"""Single-folder, metadata-only trial for a manually enabled folder Bot, on a caller-owned client.

A command starts a fresh conversation window. Each action consumes one new
menu (or an edit of the last menu). Never follow links, invent callback data,
save messages, or resubmit a callback when the result is uncertain. The
underlying transport may reconnect; this is not an exactly-once guarantee.
"""
from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import re
import unicodedata

from telethon import TelegramClient, types as tl
from telethon.errors import FloodWaitError, FloodPremiumWaitError
from telethon.tl.functions.messages import GetBotCallbackAnswerRequest

from tgdl.downloader import ANIM_EXTS, IMAGE_EXTS, VIDEO_EXTS, _media_variant, classify_message, document_filename
from tgdl.errors import TGDLInputError
from tgdl.bot_rules import USERNAME, BotRules, find_values, label as _label, match_one

_POLL_SECONDS = 1.0
_REPLY_TIMEOUT = 60.0
_RPC_TIMEOUT = 20.0
_MAX_WINDOW = 100
# Fixed bounds for one user request; a rules file cannot raise or lower them.
MAX_PAGES = 50
MAX_BATCHES = 50
MAX_ACTIONS = 3300
MAX_SECONDS = 7200

# Bot-only document support; channel monitoring still uses its existing kinds.
_ARCHIVE_MIMES = {
    ".zip": frozenset({"application/zip", "application/x-zip", "application/x-zip-compressed"}),
    ".rar": frozenset({"application/vnd.rar", "application/x-rar", "application/x-rar-compressed"}),
    ".7z": frozenset({"application/x-7z-compressed"}),
}
ARCHIVE_SUFFIXES = frozenset(_ARCHIVE_MIMES)
_ARCHIVE_MIME_TYPES = frozenset().union(*_ARCHIVE_MIMES.values())
BOT_ITEM_KINDS = frozenset({"photo", "video", "animation", "archive"})


class BotError(TGDLInputError):
    """An intentionally short, safe-to-display error without private chat text."""


class _ScanStop(BotError):
    """Keep the user-facing explanation separate from fixed diagnostic labels.

    Stops are structural (message source, payment media, buttons, counts),
    never a decision about the words in a caption, a menu or a toast.
    """

    def __init__(self, message, *, source, category, message_id=None):
        self.source, self.category, self.message_id = source, category, message_id
        suffix = f"（消息 ID {message_id}）" if message_id is not None else ""
        super().__init__(message + suffix)


class _CallbackSender:
    """One Telethon RPC submission, local to one non-idempotent button."""

    def __init__(self, sender, check):
        self._sender = sender
        self._check = check
        self._submitted = False

    def send(self, request, ordered=False):
        self._check()  # A cached flood wait may have delayed the first send.
        if self._submitted:
            raise BotError("按钮请求结果不确定，已停止，未重复点击，请在聊天中核对。")
        self._submitted = True
        return self._sender.send(request, ordered=ordered)


@dataclass(frozen=True)
class Folder:
    number: int
    name: str
    count: int
    page: int


@dataclass(frozen=True)
class Catalog:
    bot_id: int
    folders: tuple[Folder, ...]
    display_name: str = ""


@dataclass(frozen=True)
class Item:
    folder: Folder
    message_id: int
    grouped_id: int | None
    size: int | None
    kind: str
    file_name: str
    media_id: int
    caption_digest: str = sha256(b"").hexdigest()
    archive_suffix: str = ""
    message_day: str = ""  # The date supplied by the verified Bot message.
    media_suffix: str = ""  # Safe suffix from the native resolver, not a remote basename.


@dataclass(frozen=True)
class Manifest:
    bot_id: int
    items: tuple[Item, ...]
    filtered: int
    completed: tuple[Folder, ...]
    received: int = 0  # Bot's reported message count, not an attachment count.
    filtered_groups: int = 0
    # Verification evidence only. Duplicate media are not extra download choices.
    album_members: tuple[Item, ...] = ()
    count_only: int = 0  # Verified references not safe/supported for download.


def validate_bot_username(text: str) -> str:
    handle = text.strip()
    if not USERNAME.fullmatch(handle):
        raise BotError("请输入 Bot 的 @用户名，不要填写分享链接。")
    return handle


async def _rpc(action):
    try:
        return await asyncio.wait_for(action, timeout=_RPC_TIMEOUT)
    except BotError:
        raise
    except (FloodWaitError, FloodPremiumWaitError) as exc:
        raise BotError(f"Telegram 限流，请至少等待 {exc.seconds} 秒后再试。") from None
    except asyncio.TimeoutError:
        raise BotError("Telegram 请求超时，已停止，请先在聊天中确认结果。") from None
    except Exception:
        raise BotError("Telegram 请求失败，已停止，请检查账号、Bot 和网络。") from None


def _restricted(entity):
    return bool(getattr(entity, "restricted", False) or getattr(entity, "restriction_reason", None))


async def resolve_bot(client, bot_username: str, expected_bot_id: int, *, display_name: str = "") -> tl.User:
    if type(expected_bot_id) is not int or expected_bot_id <= 0:
        raise BotError("Bot ID 无效，未发送命令。")
    handle = validate_bot_username(bot_username)
    user = await _rpc(client.get_entity(handle))
    if (not isinstance(user, tl.User) or not user.bot or user.deleted or user.fake or user.scam
            or type(user.id) is not int or user.id <= 0 or _restricted(user) or user.send_paid_messages_stars
            or (user.username or "").casefold() != handle[1:].casefold()):
        raise BotError("未找到匹配的免费 Bot 私聊，请核对用户名。")
    name = (user.first_name or "") + (user.last_name or "")
    if display_name and "".join(name.split()).casefold() != "".join(display_name.split()).casefold():
        raise BotError("Bot 显示名称与规则文件不符，未发送命令。")
    if user.id != expected_bot_id:
        raise BotError("Bot 身份与规则文件记录的 ID 不符，未发送命令。")
    return user


def _text(msg) -> str:
    return (msg.message or "").strip().replace("\ufe0f", "")


def _title(msg) -> str:
    return _label(_text(msg).partition("\n")[0])


def _buttons(msg):
    markup = msg.reply_markup
    return [b for row in markup.rows for b in row.buttons] if isinstance(markup, tl.ReplyInlineMarkup) else []


def _link_only(msg) -> bool:
    """A keyboard of URL buttons only (a sponsor or share link) is never a control.

    Such a message is filtered like an ad. Its links are never opened.
    """
    buttons = _buttons(msg)
    return bool(buttons) and all(isinstance(getattr(b, "type", None), tl.InlineButtonTypeUrl) for b in buttons)


def _has_paid_request(msg) -> bool:
    return bool(isinstance(msg.media, (tl.MessageMediaInvoice, tl.MessageMediaPaidMedia))
                or getattr(msg, "paid_message_stars", None)
                or getattr(msg, "paid_suggested_post_stars", None)
                or getattr(msg, "paid_suggested_post_ton", None))


def _ordinary_callback(button) -> bool:
    return (isinstance(button, tl.KeyboardInlineButton)
            and isinstance(button.type, tl.InlineButtonTypeCallback)
            and not button.type.requires_password and bool(button.type.data))


def _callback(msg, label: str) -> bytes:
    if not isinstance(msg.reply_markup, tl.ReplyInlineMarkup):
        raise BotError("未找到当前菜单的内联按钮，已停止。")
    matches = [b for b in _buttons(msg) if _label(b.text) == label]
    if len(matches) != 1:
        raise BotError("菜单按钮缺失或不唯一，已停止。")
    button = matches[0]
    if not _ordinary_callback(button):
        raise BotError("按钮不是普通回调，已停止，不会打开链接或进行验证。")
    return button.type.data


def _menu_identity(msg):
    return msg.id, msg.message, bytes(msg.reply_markup) if msg.reply_markup else b""


def _check_panel(panel):
    if (panel.fwd_from or panel.via_bot_id or panel.grouped_id is not None or panel.noforwards
            or not isinstance(panel.media, (type(None), tl.MessageMediaEmpty, tl.MessageMediaWebPage))):
        raise BotError("菜单来源或类型不符合预期，已停止。")


def _parse_page(menu, expected_page: int, rules) -> tuple[int, int, list[Folder]]:
    lines = [s.strip() for s in _text(menu).splitlines() if s.strip()]
    match = match_one(rules.patterns.page, lines[1]) if len(lines) > 2 else None
    if _title(menu) != rules.menu.folders_title or not match:
        raise BotError("无法识别文件夹列表，已停止。")
    total, page, pages = map(int, match.groups())
    if not (page == expected_page <= pages <= MAX_PAGES and pages <= total):
        raise BotError("文件夹分页重复、顺序异常或超过试跑上限。")
    folders = []
    for line in lines[2:]:
        row = match_one(rules.patterns.row, line)
        if not row:
            raise BotError("文件夹列表格式已变化，请在聊天中核对。")
        number, name, count = row.groups()
        folder = Folder(int(number), name.strip(), int(count), page)
        if folder.number <= 0 or not folder.name or any(f.number == folder.number for f in folders):
            raise BotError("目录编号重复或文件夹名称为空，已停止。")
        _callback(menu, number)
        folders.append(folder)
    return total, pages, folders


def _one_count(msg, patterns) -> int:
    numbers = find_values(patterns, _text(msg))
    if len(numbers) != 1:
        raise BotError("无法确认消息数量，已停止。")
    return int(numbers[0][0])


def _check_jump(menu, previous, sent, total, rules):
    # Never press Jump. If present, its range is independent evidence of
    # which messages this batch belongs to, not just a decorative label.
    spans = [tuple(map(int, match)) for b in _buttons(menu)
             for match in find_values(rules.patterns.jump, unicodedata.normalize("NFKC", b.text))]
    if spans and spans != [(previous + 1, sent, total)]:
        raise BotError("跳转范围与本批发送进度不一致，已停止。")


def _batch_progress(menu, previous: int, total: int, rules) -> tuple[int, bool]:
    title = _title(menu)
    if title == rules.menu.done_title and rules.menu.batch_title not in _text(menu):
        if any(_label(b.text) == rules.menu.next_batch_button for b in _buttons(menu)):
            raise BotError("结束提示仍包含下一组，无法确认进度。")
        if _one_count(menu, rules.patterns.done) == total > previous:
            _check_jump(menu, previous, total, total, rules)
            return total, True
    if title == rules.menu.batch_title and rules.menu.done_title not in _text(menu):
        values = find_values(rules.patterns.progress, _text(menu))
        if len(values) == 1:
            sent, reported = map(int, values[0])
            if previous < sent < reported == total:
                _check_jump(menu, previous, sent, total, rules)
                return sent, False
    raise BotError("发送进度未推进或与目录不符，已停止，未重复点击。")


def _archive_name_suffix(document: tl.Document, name: str, size: int | None,
                         suffix: str | None) -> str:
    """Bind the declared archive kind to the native transfer's safe final suffix."""
    ext = (suffix or "").lower()
    attrs = document.attributes or ()
    if (ext not in ARCHIVE_SUFFIXES or not name or name != name.strip()
            or not name.lower().endswith(ext) or not name[:-len(ext)].strip(". ")
            or re.search(r'[<>:"/\\|?*\x00-\x1f\x7f]', name)
            or sum(isinstance(attr, tl.DocumentAttributeFilename) for attr in attrs) != 1
            or any(isinstance(attr, (tl.DocumentAttributeVideo, tl.DocumentAttributeAudio,
                                     tl.DocumentAttributeAnimated, tl.DocumentAttributeSticker,
                                     tl.DocumentAttributeCustomEmoji)) for attr in attrs)
            or type(size) is not int or not 0 < size < 2 ** 63):
        return ""
    mime = (document.mime_type or "").lower()
    return ext if mime in _ARCHIVE_MIMES[ext] or mime == "application/octet-stream" else ""


def _file_payload(message: tl.Message) -> tl.Document | tl.Photo | None:
    """Direct native reference; a preview, empty payload or URL is not a file."""
    media = message.media
    if isinstance(media, tl.MessageMediaDocument) and isinstance(media.document, tl.Document):
        payload = media.document
    elif isinstance(media, tl.MessageMediaPhoto) and isinstance(media.photo, tl.Photo):
        payload = media.photo
    else:
        return None
    return payload if type(payload.id) is int and payload.id else None


def item_from_message(folder: Folder, message: tl.Message) -> Item | None:
    payload = _file_payload(message)
    if payload is None or message.noforwards or message.media.ttl_seconds:
        return None
    size, suffix = _media_variant(message)
    name = document_filename(payload)
    archive_suffix = ""
    if isinstance(payload, tl.Document) and (
            (suffix or "").lower() in ARCHIVE_SUFFIXES
            or (payload.mime_type or "").lower() in _ARCHIVE_MIME_TYPES):
        # Contradictory or incomplete archive metadata cannot fall through as
        # a supported media type and falsely reconcile the Bot's count.
        archive_suffix = _archive_name_suffix(payload, name, size, suffix)
        if (not archive_suffix or _has_paid_request(message)
                or any(getattr(message.media, flag, False) for flag in ("video", "round", "voice"))):
            return None
        kind = "archive"
    else:
        kind = classify_message(message)
        if not kind or not suffix or suffix.lower() not in IMAGE_EXTS | VIDEO_EXTS | ANIM_EXTS:
            return None
    name = name or f"{message.id}{suffix or ''}"
    return Item(folder, message.id, message.grouped_id, size, kind, name, payload.id,
                sha256(_text(message).encode()).hexdigest(), archive_suffix,
                message.date.strftime("%Y%m%d") if isinstance(message.date, datetime) else "",
                archive_suffix or (suffix or "").lower())


def _group(msg):
    return ("album", msg.grouped_id) if msg.grouped_id is not None else ("message", msg.id)


def _is_manifest_ad(msg, keywords):
    """Ads are filtered out, never a reason to stop: a link-only keyboard or a word.

    The same rule applies when the queue rechecks a message before download.
    """
    text = _text(msg).casefold()
    return _link_only(msg) or any(w.strip().casefold() in text for w in keywords if w.strip())


def _ad_groups(messages, keywords):
    # An album's only caption may be on its last member, even in a later batch.
    return {_group(m) for m in messages if _is_manifest_ad(m, keywords)}


def _retained_manifest(bot_id, folder, retained, filtered, received, groups, count_only=0):
    # A duplicate payload may be the only captioned member of another album.
    # Deduplicate what can be downloaded, never the message IDs to recheck.
    kept, albums = {}, []
    for item in retained:
        if item.grouped_id is not None:
            albums.append(item)
        kept.setdefault((item.kind, item.media_id), item)
    return Manifest(bot_id, tuple(kept.values()), filtered, (folder,), received, groups,
                    tuple(albums), count_only)


def _manifest(bot_id, folder, messages, keywords, received):
    ads = _ad_groups(messages, keywords)
    entries = [(msg, item_from_message(folder, msg)) for msg in messages]
    # The current queue rechecks every downloadable album member. It cannot
    # verify an unsupported one using that download contract. Count the whole
    # group, but offer none of it rather than drop its recheck evidence.
    count_only_albums = {msg.grouped_id for msg, item in entries
                         if item is None and msg.grouped_id is not None and _file_payload(msg) is not None}
    retained, unbound, filtered, count_only = [], set(), 0, 0
    for msg, item in entries:
        if item is None and _file_payload(msg) is None:
            if msg.grouped_id is not None:
                unbound.add(msg.grouped_id)
        elif _group(msg) in ads:
            filtered += 1
        elif item is None or msg.grouped_id in count_only_albums:
            count_only += 1
        else:
            retained.append(item)
    if any(item.grouped_id in unbound for item in retained):
        raise BotError("相册包含无法核实的成员，请在聊天中核对。")
    return _retained_manifest(bot_id, folder, retained, filtered, received, len(ads), count_only)


class ScanBudget:
    """One bound for a whole user request, not a fresh budget per folder."""

    def __init__(self):
        self.remaining = MAX_ACTIONS
        self.deadline = asyncio.get_running_loop().time() + MAX_SECONDS

    def check(self, *, action=False):
        if asyncio.get_running_loop().time() >= self.deadline:
            raise BotError("Bot 扫描已到时间上限，已停止。")
        if action:
            if not self.remaining:
                raise BotError("Bot 操作已到步数上限，已停止。")
            self.remaining -= 1

    async def run(self, request):
        try:
            return await asyncio.wait_for(request, self.deadline - asyncio.get_running_loop().time())
        except asyncio.TimeoutError:
            raise BotError("Bot 扫描已到时间上限，已停止。") from None


class _Trial:
    def __init__(self, client, bot, progress, cancelled, keywords=(), *, rules: BotRules, budget=None):
        if bot.id != rules.bot_id:
            raise BotError("Bot 身份与规则文件记录的 ID 不符，未发送命令。")
        self.rules = rules
        self.budget = budget or ScanBudget()
        self.client, self.bot = client, bot
        self.progress, self.cancelled = progress, cancelled
        self.keywords = keywords
        self.high = 0
        self.received = 0
        self.phase = "读取目录"
        self.batch_number = 0
        self.message_ids = ()  # Every message of the last finished folder, for re-filtering.

    def check(self):
        self.budget.check()
        if self.cancelled and self.cancelled():
            raise BotError("已停止扫描。")

    def report(self, status):
        if self.progress:
            self.progress(status)
        self.check()

    def _verify(self, msg):
        if (not isinstance(msg, tl.Message) or not isinstance(msg.peer_id, tl.PeerUser)
                or msg.peer_id.user_id != self.bot.id or msg.sender_id != self.bot.id or msg.out):
            raise BotError("Bot 私聊出现其他操作或消息来源不符，已停止。")
        if _restricted(msg):
            raise _ScanStop("Bot 消息访问受限，已停止。", source="消息权限",
                            category="访问受限", message_id=msg.id)
        if _has_paid_request(msg):
            raise _ScanStop("Bot 请求付费，已停止。", source="消息附件",
                            category="付费媒体或账单", message_id=msg.id)

    async def _current(self, message_id, *, waiting=False):
        msg = await _rpc(self.client.get_messages(self.bot, ids=message_id))
        if msg is None and waiting:  # Bot may replace a deleted menu with a fresh one.
            return None
        self._verify(msg)
        if msg.id != message_id:
            raise BotError("原菜单已失效，请重新读取目录。")
        return msg

    async def confirm_menu(self, identity):
        """Recheck both the latest chat position and the exact keyboard."""
        self.check()
        latest = await _rpc(self.client.get_messages(self.bot, limit=1))
        if not latest or latest[0].id != self.high:
            raise BotError("聊天内容已变化，请重新读取目录。")
        self._verify(latest[0])
        current = latest[0] if identity[0] == self.high else await self._current(identity[0])
        self._verify(current)
        _check_panel(current)
        if _menu_identity(current) != identity:
            raise BotError("菜单已变化，请重新读取目录。")
        self.check()
        return current

    async def click(self, menu, label, *, expected_titles, collect=None):
        # A fully cached read need not suspend. Deliver pending task cancellation
        # before checking the menu, never after submitting the next callback.
        await asyncio.sleep(0)
        current = await self.confirm_menu(_menu_identity(menu))
        data = _callback(current, label)
        self.check()
        self.budget.check(action=True)
        request = GetBotCallbackAnswerRequest(peer=self.bot, msg_id=current.id, data=data)
        if isinstance(self.client, TelegramClient):
            # Telethon 1.46's __call__ delegates to _call, which may resubmit
            # even after a server timeout. Keep its resolver and flood checks
            # without changing the shared sender, settings, or other requests.
            sender = _CallbackSender(self.client._sender, self.check)
            answer = await _rpc(self.client._call(sender, request))
        else:
            answer = await _rpc(self.client(request))
        if not isinstance(answer, tl.messages.BotCallbackAnswer):
            raise BotError("Bot 按钮回执类型无法识别，已停止。")
        if answer.has_url or answer.url:
            raise BotError("Bot 按钮回执包含链接，已停止，不会打开链接。")
        # A toast is only a transient hint. Its words neither prove nor block
        # anything: the fresh panel, its title and the reported counts decide.
        panel = await self.reply(current, collect)
        if _title(panel) not in {_label(title) for title in expected_titles}:
            raise BotError("Bot 返回了非预期菜单，已停止，未继续点击。")
        return panel

    async def reply(self, old=None, collect=None):
        try:
            return await asyncio.wait_for(self._poll(old, collect), timeout=_REPLY_TIMEOUT)
        except asyncio.TimeoutError:
            raise BotError("等待 Bot 回复超时，已停止，未重复点击。") from None

    async def _poll(self, old, collect):
        rules = self.rules
        settled = None
        while True:
            self.check()
            await asyncio.sleep(_POLL_SECONDS)
            self.check()
            # Read one bounded action window, not the account's old history.
            rows = await _rpc(self.client.get_messages(self.bot, min_id=self.high, limit=_MAX_WINDOW))
            if len(rows) >= _MAX_WINDOW:
                raise BotError("单批消息超过安全上限，无法确认完整范围。")
            panels, messages, skipped = [], {}, []
            cursor = self.high
            for msg in reversed(rows):
                self._verify(msg)
                if msg.id <= cursor:
                    raise BotError("收到过期的 Bot 回复，已停止。")
                cursor = msg.id
                # Words never select a menu or stop a scan, and ad keywords only
                # filter the manifest. The Bot's titles, keyboards and counts decide.
                is_media = isinstance(msg.media, (tl.MessageMediaDocument, tl.MessageMediaPhoto))
                if not is_media and _title(msg) in (rules.menu.batch_title, rules.menu.done_title):
                    panels.append(msg)
                elif _link_only(msg):
                    # A sponsor or share link is filtered as an ad, never opened.
                    if collect is not None:
                        messages[msg.id] = msg
                    else:
                        skipped.append(msg.id)
                elif is_media:
                    if collect is None:
                        raise BotError("目录操作收到意外附件，已停止。")
                    if msg.reply_markup:
                        raise _ScanStop("批次中出现带操作按钮的附件，已停止。", source="媒体附件",
                                        category="交互按钮", message_id=msg.id)
                    messages[msg.id] = msg
                elif msg.reply_markup:
                    panels.append(msg)
                elif collect is not None:
                    messages[msg.id] = msg
            if not panels and old is not None:
                edited = await self._current(old.id, waiting=True)
                if edited and _menu_identity(edited) != _menu_identity(old) and (
                        edited.reply_markup or _title(edited) in (rules.menu.batch_title, rules.menu.done_title)):
                    panels.append(edited)
            if not panels:
                settled = None
                continue
            if len(panels) != 1:
                raise BotError("收到多个菜单，无法确认当前回复。")
            panel = panels[0]
            _check_panel(panel)
            if collect is not None:
                # The old panel might be edited between the history read and
                # the ID lookup. Wait for a stable window, including late albums.
                snapshot = _menu_identity(panel), tuple(
                    (m.id, m.grouped_id, m.message, m.edit_date,
                     (type(payload), payload.id) if (payload := _file_payload(m)) is not None else None)
                    for m in messages.values()
                )
                if settled != snapshot:
                    settled = snapshot
                    continue
                if not messages or (panel.id != getattr(old, "id", None) and panel.id < max(messages)):
                    raise BotError("批次内容缺失或结束后仍有消息，无法确认范围。")
                collect.extend(messages.values())
            self.high = max(self.high, panel.id, *messages, *skipped)
            self.check()
            return panel

    async def pages(self, catalog: Catalog | None = None, *, previous_terminal=None):
        rules = self.rules
        self.report("正在读取 Bot 文件夹列表…")
        await asyncio.sleep(0)
        self.check()
        if previous_terminal is not None:
            # After checkpoint I/O and account/Bot revalidation, compare to
            # the frozen end panel immediately before the next fresh command.
            await self.confirm_menu(previous_terminal)
        self.budget.check(action=True)
        command = await _rpc(self.client.send_message(self.bot, "/start"))
        if (not isinstance(command, tl.Message) or not command.out or command.chat_id != self.bot.id
                or command.id <= self.high):
            raise BotError("无法确认命令所在的会话，已停止。")
        self.high = command.id
        welcome = await self.reply()
        if _title(welcome) != rules.menu.welcome:
            raise BotError("未识别到 Bot 欢迎菜单，已停止。")
        menu = await self.click(welcome, rules.menu.folders_button, expected_titles=(rules.menu.folders_title,))
        total, pages, folders = _parse_page(menu, 1, rules)
        seen = 0
        for page in range(1, pages + 1):
            if page > 1:
                menu = await self.click(menu, rules.menu.next_page_button,
                                        expected_titles=(rules.menu.folders_title,))
                new_total, new_pages, folders = _parse_page(menu, page, rules)
                if (new_total, new_pages) != (total, pages):
                    raise BotError("目录页数或总数已变化，请重新读取。")
            if catalog is not None and (
                    total != len(catalog.folders) or pages != catalog.folders[-1].page
                    or tuple(folders) != tuple(f for f in catalog.folders if f.page == page)):
                raise BotError("目录内容或分页已变化，请重新读取。")
            seen += len(folders)
            if (page < pages and seen >= total) or (page == pages and seen != total):
                raise BotError("目录数量与列表不符，请重新读取。")
            self.report(f"读取目录：第 {page}/{pages} 页")
            yield menu, folders


async def list_folders(client, bot_username: str, *, rules: BotRules, progress=None, cancelled=None) -> Catalog:
    """Explicit first action: resolve the rules file's numeric ID before /start."""
    budget = ScanBudget()

    async def read():
        bot = await resolve_bot(client, bot_username, rules.bot_id, display_name=rules.display_name)
        trial = _Trial(client, bot, progress, cancelled, rules=rules, budget=budget)
        folders = []
        async for _, page in trial.pages():
            folders.extend(page)
        name = " ".join(part for part in (bot.first_name, bot.last_name) if part)
        return Catalog(bot.id, tuple(folders), name)

    return await budget.run(read())


async def scan_folders(client, bot_username: str, selected: Sequence[Folder],
                       keywords: Sequence[str] | None = None, *, rules: BotRules,
                       progress=None, cancelled=None) -> Manifest:
    """Scan one folder without a catalog; text-only or uncountable batches cannot be confirmed."""
    if len(selected) != 1 or not isinstance(selected[0], Folder):
        raise BotError("只能扫描一个已确认的 Bot 文件夹。")
    folder = selected[0]
    if keywords is None:
        keywords = rules.ad_keywords
    words = tuple(word.strip().casefold() for word in keywords if word.strip())
    budget = ScanBudget()
    bot = await budget.run(resolve_bot(client, bot_username, rules.bot_id, display_name=rules.display_name))
    trial = _Trial(client, bot, progress, cancelled, words, rules=rules, budget=budget)
    manifest, _ = await budget.run(_scan_folder(trial, folder))
    return manifest


async def _scan_folder(trial: _Trial, folder: Folder, catalog: Catalog | None = None, *,
                       previous_terminal=None, on_batch=None):
    """Only a complete, reconciled folder can advance the next conversation."""
    rules = trial.rules
    async for menu, folders in trial.pages(catalog, previous_terminal=previous_terminal):
        if folders[0].page == folder.page:
            if folder not in folders:
                break
            trial.phase = "打开目录"
            detail = await trial.click(menu, str(folder.number), expected_titles=(folder.name,))
            if _title(detail) != _label(folder.name) or _one_count(detail, rules.patterns.detail) != folder.count:
                raise BotError("目录详情与选择不符，请重新读取。")
            action = "正在扫描" if catalog is not None else "正在试跑"
            trial.report(f"{action}：0/{folder.count} 条")
            rows, previous = [], 0
            for batch in range(MAX_BATCHES):
                trial.phase = "下一组" if batch else "查看内容"
                trial.batch_number = batch + 1
                before = len(rows)
                detail = await trial.click(
                    detail, rules.menu.next_batch_button if batch else rules.menu.view_button,
                    expected_titles=(rules.menu.batch_title, rules.menu.done_title), collect=rows,
                )
                trial.phase = "核实批次"
                sent, complete = _batch_progress(detail, previous, folder.count, rules)
                # The Bot counts native file references, not download choices.
                # Count each message once regardless of type or known size;
                # ads/dedup and supported formats only affect the manifest.
                observed = len({m.id for m in rows[before:] if _file_payload(m) is not None})
                if observed != sent - previous:
                    raise _ScanStop(f"收到的媒体数量与 Bot 自报不一致：本批报告发送 {sent - previous} 条，"
                                    f"核实到 {observed} 条媒体或其他文件（含广告），已停止。",
                                    source="批次进度", category="媒体数量不符")
                trial.received = previous = sent
                if on_batch:
                    on_batch()
                trial.report(f"Bot 已发送：{previous}/{folder.count} 条")
                if complete:
                    terminal = _menu_identity(detail) if catalog is not None else None
                    trial.message_ids = tuple(m.id for m in rows)
                    return _manifest(trial.bot.id, folder, rows, trial.keywords, previous), terminal
            raise BotError("批次数已达安全上限，已停止。")
    raise BotError("所选目录已变化，请重新读取。")


async def refilter_folder(client, bot, folder: Folder, message_ids, keywords) -> Manifest:
    """Apply new ad keywords by re-reading a finished folder's messages by ID; no clicks."""
    words = tuple(word.strip().casefold() for word in keywords if word.strip())
    rows = []
    ids = list(message_ids)
    for start in range(0, len(ids), _MAX_WINDOW):
        chunk = ids[start:start + _MAX_WINDOW]
        found = await _rpc(client.get_messages(bot, ids=chunk))
        if not found or len(found) != len(chunk):
            raise BotError("聊天记录无法完整回读，请重新扫描这个文件夹。")
        for mid, msg in zip(chunk, found):
            if (msg is None or not isinstance(msg, tl.Message) or msg.id != mid
                    or not isinstance(msg.peer_id, tl.PeerUser) or msg.peer_id.user_id != bot.id
                    or msg.sender_id != bot.id or msg.out or _restricted(msg) or _has_paid_request(msg)):
                raise BotError("聊天记录里有消息已删除或变化，请重新扫描这个文件夹。")
            rows.append(msg)
    if len({m.id for m in rows if _file_payload(m) is not None}) != folder.count:
        raise BotError("聊天记录里的文件数量已变化，请重新扫描这个文件夹。")
    return _manifest(bot.id, folder, rows, words, folder.count)
