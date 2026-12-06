"""Resolve one t.me link with the selected Telegram account. Never join or scan."""
from __future__ import annotations

from dataclasses import dataclass
import re
from urllib.parse import parse_qsl, urlsplit

from telethon.errors import ChannelPrivateError
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import Channel, Message, MessageEmpty, PeerChannel

from tgdl.errors import TGDLInputError

MAX_MESSAGE_ID = 2**31 - 1
_USERNAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,31}", re.ASCII)
_RESERVED = {"joinchat", "share", "proxy", "socks", "addstickers", "addemoji", "boost",
             "login", "iv", "s", "c", "addlist", "invoice", "giftcode", "contact"}


def positive_id(value, maximum):
    if not re.fullmatch(r"[1-9][0-9]{0,18}", value) or int(value) > maximum:
        raise TGDLInputError("链接中的编号无效")
    return int(value)


@dataclass(frozen=True)
class MessageLink:
    peer: str | int
    mid: int
    comment: int | None = None


def parse_message_link(raw: str) -> MessageLink:
    value = raw.strip()
    if value.startswith("t.me/"):
        value = "https://" + value
    if not value or len(value) > 2048 or any(ord(c) < 33 for c in value):
        raise TGDLInputError("请粘贴一条完整的 Telegram 消息链接")
    try:
        u = urlsplit(value)
    except ValueError as exc:
        raise TGDLInputError("Telegram 消息链接格式不正确") from exc
    if u.scheme != "https" or u.netloc.lower() != "t.me" or u.fragment or "%" in u.path:
        raise TGDLInputError("仅支持 https://t.me/ 消息链接")
    parts = u.path.split("/")[1:]
    if len(parts) == 3 and parts[0] == "c":
        peer = positive_id(parts[1], 2**63 - 1)
    elif (len(parts) == 2 and _USERNAME.fullmatch(parts[0])
          and parts[0].lower() not in _RESERVED):
        peer = parts[0]
    else:
        raise TGDLInputError("请使用具体消息的链接，不支持邀请、频道首页或话题路径")
    mid = positive_id(parts[-1], MAX_MESSAGE_ID)
    comment = None
    seen = set()
    for key, val in parse_qsl(u.query, keep_blank_values=True):
        if key in seen:
            raise TGDLInputError("链接中有重复参数")
        seen.add(key)
        if key == "comment":
            comment = positive_id(val, MAX_MESSAGE_ID)
        elif key == "single" and val == "":
            continue
        else:
            raise TGDLInputError("链接含不支持的参数，请复制消息链接（支持 single、comment）")
    return MessageLink(peer, mid, comment)


@dataclass(frozen=True)
class LinkRequest:
    target: MessageLink
    original: MessageLink | None

    @classmethod
    def parse(cls, url, original=""):
        target = parse_message_link(url)
        parent = parse_message_link(original) if original.strip() else None
        if parent and (target.comment or parent.comment or not isinstance(target.peer, int)):
            raise TGDLInputError("补充原帖时，请使用讨论组的 t.me/c/…/评论编号 及频道原帖链接")
        return cls(target, parent)


@dataclass(frozen=True)
class ThreadOrigin:
    marker_mid: int  # album member that actually advertises a comment button
    album_grouped_id: int | None
    root: int       # verified forwarded message in the discussion group
    forwarded_mid: int  # original channel post identified by this forward


@dataclass(frozen=True)
class LinkedMedia:
    message: Message
    channel: Channel  # visible source folder
    peer: int         # actual transfer peer / history key
    comment: bool
    original_mid: int | None = None
    thread_origin: ThreadOrigin | None = None


def _channel_id(peer):
    return peer.channel_id if isinstance(peer, PeerChannel) else None


class LinkedItemUnavailable(TGDLInputError):
    """Only this specific item disappeared or is protected, not its entire source."""


def _permitted(obj, error=TGDLInputError):
    if getattr(obj, "noforwards", False):
        raise error("该频道或消息开启了内容保护，不下载")


async def _channel(client, peer):
    address = PeerChannel(peer) if isinstance(peer, int) else "@" + peer
    obj = await client.get_entity(address)
    if not isinstance(obj, Channel) or (isinstance(peer, int) and obj.id != peer):
        raise TGDLInputError("链接不是当前账号可读取的频道或超级群")
    _permitted(obj)
    return obj


def _deleted(message, peer, mid):
    return isinstance(message, MessageEmpty) and message.id == mid and (
        message.peer_id is None or _channel_id(message.peer_id) == peer)


async def _post(client, source, mid, *, target=False):
    m = await client.get_messages(source, ids=mid)
    error = LinkedItemUnavailable if target else TGDLInputError
    if m is None or _deleted(m, source.id, mid):
        raise error("这条消息已删除或当前账号不可读取")
    if not isinstance(m, Message) or m.date is None or m.id != mid or _channel_id(m.peer_id) != source.id:
        raise TGDLInputError("这条消息已删除或当前账号不可读取")
    _permitted(m, error)
    return m


async def resolve_link(client, request: LinkRequest):
    target = request.target
    parent = request.original or target
    reply = target.mid if request.original else target.comment
    try:
        source = await _channel(client, parent.peer)
        post = await _post(client, source, parent.mid, target=reply is None)
    except TGDLInputError:
        raise
    except (ValueError, ChannelPrivateError) as exc:
        if request.original is None and isinstance(target.peer, int) and not target.comment:
            raise TGDLInputError("当前账号无法直接读取这个链接。如果它来自评论区，请补充频道原帖链接") from exc
        raise
    if reply is None:
        return LinkedMedia(post, source, source.id, False)
    replies = getattr(post, "replies", None)
    group_id = getattr(replies, "channel_id", None)
    if not source.broadcast or not group_id or not getattr(replies, "comments", False):
        raise TGDLInputError("这个原帖没有可访问的评论区")
    if request.original and group_id != target.peer:
        raise TGDLInputError("评论链接不属于这个原帖的讨论组")
    discussion = await client(GetDiscussionMessageRequest(source, parent.mid))
    roots = [m for m in discussion.messages if _channel_id(getattr(m, "peer_id", None)) == group_id
             and getattr(getattr(m, "fwd_from", None), "channel_post", None) == parent.mid
             and _channel_id(getattr(getattr(m, "fwd_from", None), "from_id", None)) == source.id]
    group = next((g for g in discussion.chats
                  if isinstance(g, Channel) and g.id == group_id and g.megagroup), None)
    if len(roots) != 1 or group is None or not 0 < roots[0].id < reply:
        raise TGDLInputError("无法在这个原帖下确认指定评论")
    _permitted(group)
    _permitted(roots[0])
    root = roots[0].id
    message = await _read_reply(client, source, group, root, reply)
    return LinkedMedia(message, source, group_id, True)


async def _read_reply(client, source, group, root, reply):
    """Read exactly one visible item within an already validated thread."""
    group_id = group.id
    # Telegram slices before applying min/max. For INT_MAX no newer ID exists.
    upper = reply + 1 if reply < MAX_MESSAGE_ID else 0
    page = await client(GetRepliesRequest(group, root, upper, None, 0, 1, upper, reply - 1, 0))
    for entity in getattr(page, "chats", ()):
        if isinstance(entity, Channel) and entity.id in (source.id, group_id):
            _permitted(entity)
    messages = getattr(page, "messages", None)
    if isinstance(messages, (list, tuple)) and (
            not messages or (len(messages) == 1 and _deleted(messages[0], group_id, reply))):
        raise LinkedItemUnavailable("指定评论已删除或当前账号不可读取")
    if not isinstance(messages, (list, tuple)) or len(messages) != 1:
        raise TGDLInputError("无法确认指定评论，Telegram 返回的数据异常")
    from tgdl.link_thread import thread_member

    match = messages[0]
    if getattr(match, "id", None) != reply or not thread_member(match, group_id, root):
        raise TGDLInputError("未在这个原帖下找到指定评论，可能已删除或无权读取")
    _permitted(match, LinkedItemUnavailable)
    return match
