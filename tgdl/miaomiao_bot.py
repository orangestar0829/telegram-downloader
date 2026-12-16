"""Single-folder, metadata-only trial for the 妙妙屋 bot, on a caller-owned client.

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

_POLL_SECONDS = 1.0
_REPLY_TIMEOUT = 60.0
_RPC_TIMEOUT = 20.0
_MAX_WINDOW = 100
_MAX_PAGES = 20
_MAX_BATCHES = 50

# Bot-only document support; channel monitoring still uses its existing kinds.
_ARCHIVE_MIMES = {
    ".zip": frozenset({"application/zip", "application/x-zip", "application/x-zip-compressed"}),
    ".rar": frozenset({"application/vnd.rar", "application/x-rar", "application/x-rar-compressed"}),
    ".7z": frozenset({"application/x-7z-compressed"}),
}
ARCHIVE_SUFFIXES = frozenset(_ARCHIVE_MIMES)
_ARCHIVE_MIME_TYPES = frozenset().union(*_ARCHIVE_MIMES.values())
BOT_ITEM_KINDS = frozenset({"photo", "video", "animation", "archive"})

_FOLDER_LIST = "文件夹列表"
_NEXT_PAGE = "下一页"
_VIEW = "查看内容"
_NEXT_BATCH = "点击查看下一组"
_BATCH_END = "当前批次发送完成"
_FOLDER_END = "文件夹内容发送完成"
_PROMPT = re.compile(
    r"验证|密码|人机|扣除|扣费|支付|付费|购买|付款|消耗|解锁|充值|花费|"
    r"银币|金币|余额不足|星币|收费|转账|口令|安全检查|安全检测|身份核验|授权|"
    r"需付|应付|缴费|确认后|(?:关注|加入|订阅)(?:频道|群组)|"
    r"(?:请(?:您)?(?:先)?|必须|需要)(?:确认|同意|回复|输入|提交|扫码|绑定|登录|选择|点击确认)|"
    r"captcha|password|passcode|payment|pay\b|stars\b|verification|verify\b", re.I,
)
_ACTION_CUE = re.compile(
    r"请|先|需要|必须|完成|通过|输入|回复|才能|继续|身份|人机|检查|检测|"
    r"付费|需付|应付|扣费|扣除|解锁|缴费|转账|扫码|获取|"
    r"\d+(?:\.\d+)?(?:元|银币|金币|星币|积分)|(?:支付|付款|收费|充值|消耗|花费)[:¥$]?\d|"
    r"captcha|password|passcode|payment|pay\b|stars\b|verification|verify\b", re.I,
)
_NOTICE_REVIEW = re.compile(
    r"确认|是否|手动|人工|点击|同意|授权|选择|订阅|关注|加入|登录|核验|认证|"
    r"核对|扫码|客服|请先|解封|积分|扣款|开通|价格|余额|链接|跳转|重试|"
    r"失败|异常|出错|错误|警告|风险|禁止|拒绝|无权|权限不足|限流|超时|取消|[?⚠❌🚫]|"
    r"://|\b(?:www\.|t\.me/)|[a-z0-9-]+\.[a-z]{2,}\b|"
    r"\b(?:verify|verification|confirm|click|manual|login|subscribe|join|"
    r"buy|purchase|price|fee|charge|error|warning|failed|denied|retry)\b", re.I,
)
_PAGE = re.compile(r"共\s*(\d+)\s*个文件夹\s*[（(]\s*第\s*(\d+)\s*/\s*(\d+)\s*页\s*[）)]")
_ROW = re.compile(r"(\d+)\s*[.、]\s*[📁📂]\s*(.+?)\s*[（(]\s*(\d+)\s*条\s*[）)]")
_JUMP = re.compile(r"(\d+)\s*[-–—~至]\s*(\d+)\s*/\s*(\d+)\s*跳转")


class BotError(TGDLInputError):
    """An intentionally short, safe-to-display error without private chat text."""


class _ScanStop(BotError):
    """Keep the user-facing explanation separate from fixed diagnostic labels."""

    def __init__(self, message, *, source, category, word=None, message_id=None):
        self.source, self.category = source, category
        self.word, self.message_id = word, message_id
        details = [f"触发词「{word}」"] if word else []
        if message_id is not None:
            details.append(f"消息 ID {message_id}")
        super().__init__(message + ("（" + "，".join(details) + "）" if details else ""))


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
    if not re.fullmatch(r"@[a-zA-Z][a-zA-Z0-9_]{3,31}", handle):
        raise BotError("请输入妙妙屋 Bot 的 @用户名，不要填写分享链接。")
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


async def resolve_bot(client, bot_username: str, expected_bot_id: int | None = None) -> tl.User:
    handle = validate_bot_username(bot_username)
    user = await _rpc(client.get_entity(handle))
    if (not isinstance(user, tl.User) or not user.bot or user.deleted or user.fake or user.scam
            or not user.id or user.send_paid_messages_stars
            or (user.username or "").casefold() != handle[1:].casefold()):
        raise BotError("未找到匹配的免费 Bot 私聊，请核对用户名。")
    name = (user.first_name or "") + (user.last_name or "")
    if "".join(name.split()).casefold() != "妙妙屋【严】选bot":
        raise BotError("Bot 显示名称与妙妙屋不匹配，未发送命令。")
    if expected_bot_id is not None and user.id != expected_bot_id:
        raise BotError("Bot 身份已变化，请重新读取目录。")
    return user


def _label(text: str) -> str:
    # Strip only the known menu decorations, never extra words or prices.
    return re.sub(r"^[🗂➡📋✅🤖📁📂]\s*", "", text.replace("\ufe0f", "").strip())


def _text(msg) -> str:
    return (msg.message or "").strip().replace("\ufe0f", "")


def _title(msg) -> str:
    return _label(_text(msg).partition("\n")[0])


def _check_prompt(text: str, *, caption=False, source="媒体说明", message_id=None):
    # The welcome message includes an informational balance, not a charge.
    text = re.sub(r"(?m)^\s*💰?\s*您的银币余额\s*[:：]\s*\d+\s*$", "", text)
    text = unicodedata.normalize("NFKC", text)
    compact = re.sub(r"[\s\u200b-\u200f\u2060\ufeff]+", "", text)
    # Captions can describe a subject ("支付系统原理") rather than ask
    # for an action. A price, instruction or challenge is still a hard stop
    # even on an album member or a message matching an ad keyword.
    hit = _PROMPT.search(text) or _PROMPT.search(compact)
    if hit and (not caption or _ACTION_CUE.search(text) or _ACTION_CUE.search(compact)):
        word = hit.group().casefold()
        if word in {"验证", "密码", "人机", "口令", "安全检查", "安全检测", "身份核验", "授权",
                    "captcha", "password", "passcode", "verification", "verify"}:
            category = "验证或授权"
        elif word.startswith(("关注", "加入", "订阅", "请", "必须", "需要", "确认")):
            category = "人工操作"
        else:
            category = "支付或币值"
        raise _ScanStop("Bot 提示付费、验证或其他人工操作，已停止。",
                        source=source, category=category, word=word, message_id=message_id)


def _sponsor_label(text):
    return "赞助" in text or "广告" in text


def _passive_ad_links(msg, ad):
    """Allow a standalone sponsor's URL keyboard as discarded data only."""
    if not ad or msg.grouped_id is not None or not isinstance(msg.reply_markup, tl.ReplyInlineMarkup):
        return False
    buttons = [b for row in msg.reply_markup.rows for b in row.buttons]
    if not buttons or not all(isinstance(b.type, tl.InlineButtonTypeUrl) for b in buttons):
        return False
    for button in buttons:
        _check_prompt(button.text, source="广告按钮")
    return True


_REWARD_LINE = re.compile(
    r"(?:赞助)?奖励[:：]?(?:[+]?[0-9]+(?:银币|金币|星币)|(?:银币|金币|星币)[+][0-9]+)[。！!]?"
)


def _sponsor_notice(msg) -> str | None:
    """Ignore informational reward amounts only within the known passive ad.

    This is a projection for prompt checks, not a menu or a completion signal.
    Keep the original messages for counting, filtering and change detection.
    """
    text = _text(msg)
    if (not text.startswith("【妙妙屋】") or msg.fwd_from or msg.via_bot_id or msg.noforwards
            or not isinstance(msg.media, (type(None), tl.MessageMediaEmpty, tl.MessageMediaWebPage,
                                          tl.MessageMediaPhoto, tl.MessageMediaDocument))
            or (msg.reply_markup and not _passive_ad_links(msg, True))):
        return None
    lines = text.splitlines()
    compact = ["".join(unicodedata.normalize("NFKC", line).split()) for line in lines]
    if (len(lines) < 3 or compact[0] != "【妙妙屋】赞助奖励更新"
            or compact[-1] not in {"【赞助奖励获取请点击此处】", "👉【赞助奖励获取请点击此处】👈"}):
        return None
    # Unknown body lines retain the full prompt check, including all prices.
    if any(line not in {"", "【点击跳转】"} and not _REWARD_LINE.fullmatch(line)
           for line in compact[1:-1]):
        return text
    return "\n".join((lines[0], lines[-1]))


_SPONSOR_WEAK_TERMS = re.compile(r"银币|解锁")
_SPONSOR_EXTERNAL_JOIN = re.compile(
    r"点击(?:下方|以下|活动|推广)?链接(?:进群|入群|加群|加入群组)"
    r"(?=解锁(?:其他|更多|完整版|专题|独立|活动))"
)
_SPONSOR_NO_CHARGE = re.compile(r"(?:无需|不需要|不用)付费[。！!]?\Z")
_SPONSOR_MEDIA_GATE = re.compile(
    r"请先|先(?:完成|解锁|验证|授权|付款|加群|入群|进群|加入|点击)|须|必需|务必|需要|"
    r"否则|才(?:能|可)|方可|继续|下一(?:组|批)|余下|剩余|限时加入|仅限|只限|"
    r"(?:当前|本|此|该)(?:目录|文件夹|批(?:次)?|组|资源|内容|附件)|"
    r"关注|订阅|充值|扣币|交易|手续费|券码|验证码|扫码|"
    r"\d+(?:\.\d+)?银币|解锁(?:价格|费用)?[:：]?\d|"
    r"captcha|verif(?:y|ication)|purchase|checkout|unlockaccess|paywall|buy|join|subscribe",
    re.I,
)


def _has_paid_request(msg) -> bool:
    return bool(isinstance(msg.media, (tl.MessageMediaInvoice, tl.MessageMediaPaidMedia))
                or getattr(msg, "paid_message_stars", None)
                or getattr(msg, "paid_suggested_post_stars", None)
                or getattr(msg, "paid_suggested_post_ton", None))


def _sponsor_media_prompt(msg, text, notice):
    """Project only weak words in a recognized, non-interactive media ad.

    The unchanged batch protocol must still prove each next/final panel and
    its media count. A custom filter word alone cannot select this branch.
    """
    if notice != text:
        return notice or text
    lines = text.splitlines()
    body_lines = [unicodedata.normalize("NFKC", line).strip() for line in lines[1:-1]]
    body = "\n".join(line for line in body_lines if not _SPONSOR_NO_CHARGE.fullmatch(line))
    body = re.sub(r"[\s\u200b-\u200f\u2060\ufeff]+", "", body)
    weak = _SPONSOR_WEAK_TERMS.search(body)
    if weak is None:
        return text
    if msg.media.ttl_seconds or not (
            isinstance(getattr(msg.media, "photo", None), tl.Photo)
            or isinstance(getattr(msg.media, "document", None), tl.Document)):
        return text
    if msg.reply_markup is not None:
        raise _ScanStop("广告附件包含未核实的按钮，已停止。",
                        source="媒体附件", category="交互按钮", message_id=msg.id)
    # Check obligations and references to this batch *before* stripping any
    # external invitation. A promotional-looking link may still be a gate.
    # Check the whole rest of the caption, not the first weak word.
    non_invite = _SPONSOR_EXTERNAL_JOIN.sub("", body)
    _check_prompt(_SPONSOR_WEAK_TERMS.sub("", non_invite), source="广告媒体说明", message_id=msg.id)
    if _SPONSOR_MEDIA_GATE.search(body) or re.search(r"(?:加|进|入)群|加入", non_invite):
        raise _ScanStop("广告附件包含需要核对的条件，已停止。",
                        source="广告媒体说明", category="人工操作", message_id=msg.id)
    return "\n".join((lines[0], lines[-1]))


def _ordinary_callback(button) -> bool:
    return (isinstance(button, tl.KeyboardInlineButton)
            and isinstance(button.type, tl.InlineButtonTypeCallback)
            and not button.type.requires_password and bool(button.type.data))


def _callback(msg, label: str) -> bytes:
    if not isinstance(msg.reply_markup, tl.ReplyInlineMarkup):
        raise BotError("未找到当前菜单的内联按钮，已停止。")
    matches = [b for row in msg.reply_markup.rows for b in row.buttons if _label(b.text) == label]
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
    _check_prompt(_text(panel), source="菜单正文")


def _parse_page(menu, expected_page: int) -> tuple[int, int, list[Folder]]:
    lines = [s.strip() for s in _text(menu).splitlines() if s.strip()]
    match = _PAGE.fullmatch(lines[1]) if len(lines) > 2 else None
    if _title(menu) != _FOLDER_LIST or not match:
        raise BotError("无法识别文件夹列表，已停止。")
    total, page, pages = map(int, match.groups())
    if not (page == expected_page <= pages <= _MAX_PAGES and pages <= total):
        raise BotError("文件夹分页重复、顺序异常或超过试跑上限。")
    folders = []
    for line in lines[2:]:
        row = _ROW.fullmatch(line)
        if not row:
            raise BotError("文件夹列表格式已变化，请在聊天中核对。")
        number, name, count = row.groups()
        folder = Folder(int(number), name.strip(), int(count), page)
        if folder.number <= 0 or not folder.name or any(f.number == folder.number for f in folders):
            raise BotError("目录编号重复或文件夹名称为空，已停止。")
        _callback(menu, number)
        folders.append(folder)
    return total, pages, folders


def _one_count(msg, pattern: str) -> int:
    numbers = re.findall(pattern, _text(msg))
    if len(numbers) != 1:
        raise BotError("无法确认消息数量，已停止。")
    return int(numbers[0])


def _check_jump(menu, previous, sent, total, *, required=False):
    # Never press Jump. If present, its range is independent evidence of
    # which messages this batch belongs to, not just a decorative label.
    if not isinstance(menu.reply_markup, tl.ReplyInlineMarkup):
        if required:
            raise BotError("未找到本批跳转范围，未点击下一组。")
        return
    spans = [tuple(map(int, match.groups()))
             for row in menu.reply_markup.rows for b in row.buttons
             for match in _JUMP.finditer(unicodedata.normalize("NFKC", b.text))]
    if (spans or required) and spans != [(previous + 1, sent, total)]:
        raise BotError("跳转范围与本批发送进度不一致，已停止。")


def _batch_progress(menu, previous: int, total: int) -> tuple[int, bool]:
    title = _title(menu)
    if title == _FOLDER_END and _BATCH_END not in _text(menu):
        if isinstance(menu.reply_markup, tl.ReplyInlineMarkup) and any(
                "下一组" in b.text for row in menu.reply_markup.rows for b in row.buttons):
            raise BotError("结束提示仍包含下一组，无法确认进度。")
        if _one_count(menu, r"共发送\s*(\d+)\s*条消息") == total > previous:
            _check_jump(menu, previous, total, total)
            return total, True
    if title == _BATCH_END and _FOLDER_END not in _text(menu):
        values = re.findall(r"已发送\s*[:：]\s*(\d+)\s*/\s*(\d+)\s*条消息", _text(menu))
        if len(values) == 1:
            sent, reported = map(int, values[0])
            if previous < sent < reported == total:
                _check_jump(menu, previous, sent, total)
                return sent, False
    raise BotError("发送进度未推进或与目录不符，已停止，未重复点击。")


def _verified_unknown_next(panel, *, action_menu_id, previous, sent, total):
    """Validate the known partial panel independently of an unknown toast."""
    lines = [line.strip() for line in unicodedata.normalize("NFKC", _text(panel)).splitlines()
             if line.strip()]
    if (panel.id <= action_menu_id or _title(panel) != _BATCH_END or len(lines) != 3
            or not re.fullmatch(r"已发送\s*:\s*\d+\s*/\s*\d+\s*条消息", lines[1])
            or not re.fullmatch(r"点击下方按钮查看下一组文件\s*↓?", lines[2])):
        raise BotError("本批回执未识别，未核实下一组面板格式，未点击下一组。")
    if (sent, False) != _batch_progress(panel, previous, total):
        raise BotError("本批回执未识别，下一组进度不匹配，已停止。")
    _check_jump(panel, previous, sent, total, required=True)
    for row in panel.reply_markup.rows:
        for button in row.buttons:
            label = _label(unicodedata.normalize("NFKC", button.text))
            if (label not in {_NEXT_BATCH, "文件夹详情", "☆ 收藏", "收藏", _FOLDER_LIST}
                    and not _JUMP.fullmatch(label.removeprefix("📍").strip())):
                raise BotError("本批出现预期之外的按钮，未点击下一组。")
    _callback(panel, _NEXT_BATCH)  # Unique, ordinary callback only.


def _plain_terminal(panel) -> bool:
    # A preview or hidden URL can change without changing the text or keys.
    return (isinstance(panel.media, (type(None), tl.MessageMediaEmpty))
            and not any(isinstance(e, (tl.MessageEntityUrl, tl.MessageEntityTextUrl))
                        for e in panel.entities or ()))


def _can_restart_after_unknown(panel, *, action_menu_id, previous, total) -> bool:
    """Stronger than a checkpoint: prove a fresh final page, never click it."""
    lines = [line.strip() for line in unicodedata.normalize("NFKC", _text(panel)).splitlines()
             if line.strip()]
    if (panel.id <= action_menu_id or _title(panel) != _FOLDER_END or len(lines) != 2
            or not re.fullmatch(r"共发送\s*\d+\s*条消息", lines[1])
            or not isinstance(panel.reply_markup, tl.ReplyInlineMarkup) or not _plain_terminal(panel)):
        return False
    # _batch_progress already checked the reported total and any visible
    # range. Here the exact final range and a unique list button are required.
    seen = set()
    for row in panel.reply_markup.rows:
        for button in row.buttons:
            if not _ordinary_callback(button):
                return False
            label = _label(unicodedata.normalize("NFKC", button.text))
            if label.removeprefix("🗃").strip() == _FOLDER_LIST:
                label = _FOLDER_LIST
            elif label in {"☆ 收藏", "收藏"}:
                label = "收藏"
            elif label != "文件夹详情":
                span = _JUMP.fullmatch(label.removeprefix("📍").strip())
                if not span or tuple(map(int, span.groups())) != (previous + 1, total, total):
                    return False
                label = "跳转"
            if label in seen:
                return False
            seen.add(label)
    return {"跳转", _FOLDER_LIST} <= seen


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
    # These are the existing filter rules. An ad admitted by the weak-word
    # exception has a sponsor notice and is never downloadable, even with
    # custom keywords that do not match it.
    text = _text(msg)
    return (_sponsor_notice(msg) is not None
            or _passive_ad_links(msg, _sponsor_label(text))
            or any(k.strip().casefold() in text.casefold() for k in keywords if k.strip()))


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


class _Trial:
    def __init__(self, client, bot, progress, cancelled, keywords=()):
        self.client, self.bot = client, bot
        self.progress, self.cancelled = progress, cancelled
        self.keywords = keywords
        self.high = 0
        self.read_only = False
        self.verified_next = None
        self.received = 0
        self.phase = "读取目录"
        self.batch_number = 0

    def check(self):
        if self.cancelled and self.cancelled():
            raise BotError("已停止妙妙屋试跑。")

    def report(self, status):
        if self.progress:
            self.progress(status)
        self.check()

    def _verify(self, msg):
        if (not isinstance(msg, tl.Message) or not isinstance(msg.peer_id, tl.PeerUser)
                or msg.peer_id.user_id != self.bot.id or msg.sender_id != self.bot.id or msg.out):
            raise BotError("Bot 私聊出现其他操作或消息来源不符，已停止。")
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
        allow_next = self.read_only and self.verified_next is not None
        if self.read_only and (not allow_next or label != _NEXT_BATCH or collect is None
                               or self.verified_next != _menu_identity(menu)):
            raise BotError("上次按钮回执未识别，已停止，未继续点击。")
        if allow_next:
            self.verified_next = None
        # A fully cached read need not suspend. Deliver pending task cancellation
        # before checking the menu, never after submitting the next callback.
        await asyncio.sleep(0)
        current = await self.confirm_menu(_menu_identity(menu))
        data = _callback(current, label)
        self.check()
        request = GetBotCallbackAnswerRequest(peer=self.bot, msg_id=current.id, data=data)
        if allow_next:
            # Only the freshly rechecked next callback consumes this proof.
            # Its own response may put us back into read-only mode.
            self.read_only = False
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
        notice = unicodedata.normalize("NFKC", answer.message or "").strip()
        _check_prompt(notice, source="按钮回执")
        if notice:
            # alert/native_ui only affect presentation. A toast needs the
            # same checks as a dialog, plus a fresh panel in both cases.
            status = _label(notice).strip(" .。！!…")
            if status not in {
                "文件夹列表", "加载中", "正在加载", "加载成功", "请稍候",
                "请稍等", "已加载", "已切换", "已打开文件夹列表",
                "正在发送", "发送中", "正在发送内容", "正在发送文件",
                "开始发送", "已发送", "发送完成",
            }:
                step = "打开文件夹" if label.isdecimal() else label
                if (label not in (_VIEW, _NEXT_BATCH) or collect is None
                        or _NOTICE_REVIEW.search(notice)):
                    raise BotError(f"「{step}」返回需要核对的提示，已停止，请查看 Bot 对话。")
                # The bot may already have sent everything despite a novel
                # status toast. Observe this action only; the notice itself
                # never authorizes another click or proves completion.
                self.read_only = True
                self.report(f"「{step}」回执未识别，正在核对本批消息和结束提示…")
        panel = await self.reply(current, collect)
        if _title(panel) not in expected_titles:
            raise BotError("Bot 返回了非预期菜单，已停止，未继续点击。")
        return panel

    async def reply(self, old=None, collect=None):
        try:
            return await asyncio.wait_for(self._poll(old, collect), timeout=_REPLY_TIMEOUT)
        except asyncio.TimeoutError:
            raise BotError("等待 Bot 回复超时，已停止，未重复点击。") from None

    async def _poll(self, old, collect):
        settled = None
        while True:
            self.check()
            await asyncio.sleep(_POLL_SECONDS)
            self.check()
            # Read one bounded action window, not the account's old history.
            rows = await _rpc(self.client.get_messages(self.bot, min_id=self.high, limit=_MAX_WINDOW))
            if len(rows) >= _MAX_WINDOW:
                raise BotError("单批消息超过安全上限，无法确认完整范围。")
            panels, messages = [], {}
            cursor = self.high
            for msg in reversed(rows):
                self._verify(msg)
                if msg.id <= cursor:
                    raise BotError("收到过期的 Bot 回复，已停止。")
                cursor = msg.id
                text = _text(msg)
                # Download filters never select a menu, suppress a challenge
                # or authorize a callback. Only the Bot's own format matters.
                ad = collect is not None and (
                    _sponsor_label(text) or any(k in text.casefold() for k in self.keywords))
                notice = _sponsor_notice(msg) if ad else None
                if isinstance(msg.media, (tl.MessageMediaDocument, tl.MessageMediaPhoto)):
                    if collect is None:
                        raise BotError("目录操作收到意外附件，已停止。")
                    prompt = _sponsor_media_prompt(msg, text, notice) if ad else text
                    _check_prompt(prompt, caption=True, source="广告媒体说明" if ad else "媒体说明",
                                  message_id=msg.id)
                    if msg.reply_markup and not _passive_ad_links(msg, ad):
                        raise _ScanStop("批次中出现需要核对的交互附件，已停止。",
                                        source="媒体附件", category="交互按钮")
                    messages[msg.id] = msg
                    continue
                is_progress = _title(msg) in (_BATCH_END, _FOLDER_END)
                if is_progress or (msg.reply_markup and not ad):
                    _check_prompt(text, source="菜单正文")
                elif ad:
                    _check_prompt(notice or text, source="广告正文")
                else:
                    _check_prompt(text, source="普通正文")
                if is_progress:
                    panels.append(msg)
                elif ad:
                    if msg.reply_markup and not _passive_ad_links(msg, ad):
                        raise _ScanStop("赞助消息中出现需要核对的交互按钮，已停止。",
                                        source="广告消息", category="交互按钮")
                    messages[msg.id] = msg  # A text ad can have its own inline links.
                elif msg.reply_markup:
                    panels.append(msg)
                elif collect is not None:
                    messages[msg.id] = msg
            if not panels and old is not None:
                edited = await self._current(old.id, waiting=True)
                if edited and _menu_identity(edited) != _menu_identity(old) and (
                        edited.reply_markup or _title(edited) in (_BATCH_END, _FOLDER_END)):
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
            self.high = max(self.high, panel.id, *messages)
            self.check()
            return panel

    async def pages(self, catalog: Catalog | None = None, *, previous_terminal=None):
        self.report("正在读取妙妙屋文件夹列表…")
        await asyncio.sleep(0)
        self.check()
        if previous_terminal is not None:
            # After checkpoint I/O and account/Bot revalidation, compare to
            # the frozen end panel immediately before the next fresh command.
            identity, require_plain = previous_terminal
            current = await self.confirm_menu(identity)
            if require_plain and not _plain_terminal(current):
                raise BotError("文件夹结束提示已变化，未继续下一目录。")
        command = await _rpc(self.client.send_message(self.bot, "/start"))
        if (not isinstance(command, tl.Message) or not command.out or command.chat_id != self.bot.id
                or command.id <= self.high):
            raise BotError("无法确认命令所在的会话，已停止。")
        self.high = command.id
        welcome = await self.reply()
        if _title(welcome) != "欢迎使用网盘机器人" or "资源统计" not in _text(welcome):
            raise BotError("未识别到妙妙屋欢迎菜单，已停止。")
        menu = await self.click(welcome, _FOLDER_LIST, expected_titles=(_FOLDER_LIST,))
        total, pages, folders = _parse_page(menu, 1)
        seen = 0
        for page in range(1, pages + 1):
            if page > 1:
                menu = await self.click(menu, _NEXT_PAGE, expected_titles=(_FOLDER_LIST,))
                new_total, new_pages, folders = _parse_page(menu, page)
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


async def list_folders(client, bot_username: str, *, progress=None, cancelled=None) -> Catalog:
    """List metadata only. Never open a folder or send its contents."""
    bot = await resolve_bot(client, bot_username)
    trial = _Trial(client, bot, progress, cancelled)
    folders = []
    async for _, page in trial.pages():
        folders.extend(page)
    name = " ".join(part for part in (bot.first_name, bot.last_name) if part)
    return Catalog(bot.id, tuple(folders), name)


async def scan_folders(client, bot_username: str, selected: Sequence[Folder],
                       keywords: Sequence[str] = ("赞助",), *, expected_bot_id: int,
                       progress=None, cancelled=None) -> Manifest:
    """Trial one media folder; text-only or uncountable batches cannot be confirmed."""
    if len(selected) != 1 or not isinstance(selected[0], Folder) or not expected_bot_id:
        raise BotError("试跑只支持一个已确认的 Bot 文件夹。")
    folder = selected[0]
    words = tuple(word.strip().casefold() for word in keywords if word.strip())
    if not words:
        raise BotError("请至少填写一个广告关键词。")
    bot = await resolve_bot(client, bot_username, expected_bot_id)
    trial = _Trial(client, bot, progress, cancelled, words)
    manifest, _ = await _scan_folder(trial, folder)
    return manifest


async def _scan_folder(trial: _Trial, folder: Folder, catalog: Catalog | None = None, *,
                       previous_terminal=None, on_batch=None):
    """Only a complete, reconciled folder can advance the next conversation."""
    async for menu, folders in trial.pages(catalog, previous_terminal=previous_terminal):
        if folders[0].page == folder.page:
            if folder not in folders:
                break
            trial.phase = "打开目录"
            detail = await trial.click(menu, str(folder.number), expected_titles=(folder.name,))
            if (_title(detail) != folder.name or "内容统计" not in _text(detail)
                    or _one_count(detail, r"消息数\s*[:：]\s*(\d+)\s*条") != folder.count):
                raise BotError("目录详情与选择不符，请重新读取。")
            action = "正在扫描" if catalog is not None else "正在试跑"
            trial.report(f"{action}：0/{folder.count} 条")
            rows, previous = [], 0
            for batch in range(_MAX_BATCHES):
                trial.phase = "下一组" if batch else "查看内容"
                trial.batch_number = batch + 1
                before = len(rows)
                action_menu_id = detail.id
                detail = await trial.click(
                    detail, _NEXT_BATCH if batch else _VIEW,
                    expected_titles=(_BATCH_END, _FOLDER_END), collect=rows,
                )
                trial.phase = "核实批次"
                sent, complete = _batch_progress(detail, previous, folder.count)
                # The Bot counts native file references, not download choices.
                # Count each message once regardless of type or known size;
                # ads/dedup and supported formats only affect the manifest.
                observed = len({m.id for m in rows[before:] if _file_payload(m) is not None})
                if observed != sent - previous:
                    raise _ScanStop(f"收到的媒体数量与 Bot 自报不一致：本批报告发送 {sent - previous} 条，"
                                    f"核实到 {observed} 条媒体或其他文件（含广告），已停止。",
                                    source="批次进度", category="媒体数量不符")
                if trial.read_only:
                    if not complete:
                        if catalog is None:
                            raise BotError("本批回执未识别，尚未收到文件夹结束提示，未点击下一组。")
                        _verified_unknown_next(detail, action_menu_id=action_menu_id,
                                               previous=previous, sent=sent, total=folder.count)
                        trial.verified_next = _menu_identity(detail)
                    elif _NOTICE_REVIEW.search(unicodedata.normalize("NFKC", _text(detail))):
                        raise BotError("文件夹结束提示包含需要核对的信息，已停止。")
                terminal = None
                if complete and catalog is not None and (
                        not trial.read_only or _can_restart_after_unknown(
                            detail, action_menu_id=action_menu_id, previous=previous, total=folder.count)):
                    terminal = _menu_identity(detail), trial.read_only
                trial.received = previous = sent
                if on_batch:
                    on_batch()
                trial.report(f"Bot 已发送：{previous}/{folder.count} 条")
                if complete:
                    return _manifest(trial.bot.id, folder, rows, trial.keywords, previous), terminal
            raise BotError("试跑批次数已达安全上限，已停止。")
    raise BotError("所选目录已变化，请重新读取。")
