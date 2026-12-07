"""Resolve the visible members of the media group containing a manual link."""
from __future__ import annotations

from dataclasses import replace

from telethon.tl.functions.messages import GetHistoryRequest, GetRepliesRequest
from telethon.tl.types import Channel, Message, MessageEmpty, MessageService

from tgdl.errors import TGDLInputError
from tgdl.message_links import MAX_MESSAGE_ID, _channel_id, _permitted, _post, resolve_link

# Telegram groups at most ten media in a sendMultiMedia call. Look around the
# anchor in *visible message order*, not an assumed run of consecutive IDs.
# https://core.telegram.org/api/offsets documents this centered-page pattern.
_HALF_WINDOW = 20
_MAX_PAGES = 2 * _HALF_WINDOW + 2


async def _members(client, item, peer, *, root=None, on_skip=None):
    if root is not None:
        from tgdl.link_thread import thread_member

    mid, grouped = item.message.id, item.message.grouped_id
    members = {}
    older_count = 0
    offset = mid
    floor = root or 0
    for page_index in range(_MAX_PAGES):
        centered = page_index == 0
        # The centered page starts up to 20 visible entries above the anchor;
        # Telegram may shorten it at the *bottom*, even before reaching the
        # anchor. Subsequent requests read older entries from the actual cursor.
        limit = 2 * _HALF_WINDOW if centered else _HALF_WINDOW
        params = dict(peer=peer, offset_id=offset, offset_date=None,
                      add_offset=-_HALF_WINDOW if centered else 0,
                      limit=limit, max_id=0, min_id=floor, hash=0)
        request = (GetHistoryRequest(**params) if root is None
                   else GetRepliesRequest(msg_id=root, **params))
        page = await client(request)
        rows = getattr(page, "messages", None)
        if not isinstance(rows, (list, tuple)) or len(rows) > limit:
            raise TGDLInputError("相册结果异常，无法确认相册成员")
        for entity in getattr(page, "chats", ()):
            if isinstance(entity, Channel) and entity.id in (item.channel.id, item.peer):
                _permitted(entity)
        if not rows:
            break

        previous = MAX_MESSAGE_ID + 1 if centered else offset + 1
        cursor = None
        for message in rows:
            row_id = getattr(message, "id", None)
            if not isinstance(row_id, int) or not 0 < row_id < previous:
                raise TGDLInputError("相册分页编号异常，无法确认相册成员")
            previous = row_id
            if not centered and row_id == offset:
                # A repeated boundary row doesn't count as forward progress.
                continue
            row_peer = _channel_id(getattr(message, "peer_id", None))
            empty_or_service = isinstance(message, (MessageEmpty, MessageService))
            if row_id <= floor or (row_peer != item.peer
                                   and not (isinstance(message, MessageEmpty) and message.peer_id is None)):
                continue
            if not empty_or_service and (not isinstance(message, Message) or message.date is None
                    or root is not None and not thread_member(message, item.peer, root)):
                continue

            cursor = row_id
            older_count += row_id < mid
            if not empty_or_service and message.grouped_id == grouped:
                members[row_id] = message
        if cursor is None:
            raise TGDLInputError("相册分页没有向前推进，无法确认相册成员")
        if cursor <= mid and mid not in members:
            # If the anchor disappeared/changed while fetching, don't use a stale copy.
            raise TGDLInputError("无法在当前消息范围重新确认相册中的指定消息")
        if mid in members and (older_count >= _HALF_WINDOW or cursor == floor + 1):
            break
        offset = cursor
    else:
        raise TGDLInputError("相册分页超过检查上限，不能确认已读完")

    if mid not in members:
        raise TGDLInputError("无法在当前消息范围重新确认相册中的指定消息")
    _permitted(members[mid])
    for member_id, message in sorted(members.items()):
        if message.noforwards:
            if on_skip:
                on_skip(f"相册消息 {member_id} 开启了内容保护，已跳过")
            continue
        yield replace(item, message=message)


async def iter_channel_album(client, item, *, on_skip=None):
    """Expand a resolved ordinary post, including a direct message from an accessible group."""
    if item.comment or item.peer != item.channel.id:
        raise TGDLInputError("请通过频道原帖的评论区读取评论相册")
    if not item.message.grouped_id:
        yield item
        return
    async for member in _members(client, item, item.channel, on_skip=on_skip):
        yield member


async def iter_album(client, request, *, on_skip=None):
    """Expand one album, keeping comment album requests inside the verified thread."""
    item = await resolve_link(client, request)
    if not item.comment:
        async for member in iter_channel_album(client, item, on_skip=on_skip):
            yield member
        return
    if not item.message.grouped_id:
        yield item
        return
    from tgdl.link_thread import discussion_root

    origin = request.original or request.target
    post = await _post(client, item.channel, origin.mid)
    binding = await discussion_root(client, item.channel, post)
    if binding is None or binding[0].id != item.peer:
        raise TGDLInputError("评论所属讨论组已改变，无法确认相册")
    group, root = binding
    item = replace(item, original_mid=origin.mid)
    async for member in _members(client, item, group, root=root, on_skip=on_skip):
        yield member
