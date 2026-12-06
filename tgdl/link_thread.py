"""Enumerate one channel post's visible comment thread; never read group history."""
from __future__ import annotations

from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import Channel, Message, MessageEmpty, MessageService

from tgdl.errors import TGDLInputError
from tgdl.message_links import (MAX_MESSAGE_ID, LinkedMedia, ThreadOrigin, _channel, _channel_id,
                                _permitted, _post, _read_reply, resolve_link)

_PAGE = 50


async def _discussion_binding(client, source, post, siblings):
    """Bind the forwarded discussion root to *this* broadcast and post, not its position."""
    _permitted(source)
    _permitted(post)
    if not source.broadcast or _channel_id(post.peer_id) != source.id:
        raise TGDLInputError("请使用广播频道的原帖链接，而不是讨论组消息链接")
    replies = post.replies
    if not getattr(replies, "comments", False):
        return None
    group_id = replies.channel_id
    if not group_id:
        raise TGDLInputError("原帖标有评论，但未能确认关联的讨论组")
    result = await client(GetDiscussionMessageRequest(source, post.id))
    for entity in result.chats:
        if isinstance(entity, Channel) and entity.id == source.id:
            _permitted(entity)
    groups = [g for g in result.chats if isinstance(g, Channel) and g.id == group_id and g.megagroup]
    roots = [m for m in result.messages if isinstance(m, Message) and m.date is not None
             and 0 < m.id <= MAX_MESSAGE_ID and _channel_id(m.peer_id) == group_id
             and getattr(m.fwd_from, "channel_post", None) in siblings
             and _channel_id(getattr(m.fwd_from, "from_id", None)) == source.id]
    # An album can have a single comment button on a sibling. Prefer this post's
    # own verified forward; accept a unique verified sibling only within this album.
    exact = [m for m in roots if m.fwd_from.channel_post == post.id]
    roots = exact or roots
    if len(groups) != 1 or len(roots) != 1:
        raise TGDLInputError("无法确认这条原帖对应的讨论组和评论起点")
    _permitted(groups[0])
    _permitted(roots[0])
    return groups[0], roots[0].id, roots[0].fwd_from.channel_post


async def discussion_root(client, source, post):
    """Exact-post binding used to resolve an album anchored to a particular comment."""
    binding = await _discussion_binding(client, source, post, {post.id})
    return binding[:2] if binding is not None else None


def thread_member(message, group_id, root_id):
    """Direct and nested comments have different reply headers in Telegram."""
    if (not isinstance(message, Message) or message.date is None or message.id <= root_id
            or _channel_id(message.peer_id) != group_id):
        return False
    header = message.reply_to
    top = getattr(header, "reply_to_top_id", None)
    if top is not None:
        # The top ID is local to this supergroup even if reply_to_peer_id
        # identifies an externally quoted message.
        return top == root_id
    target = getattr(header, "reply_to_peer_id", None)
    return ((target is None or _channel_id(target) == group_id)
            and getattr(header, "reply_to_msg_id", None) == root_id)


async def iter_thread(client, request, *, on_skip=None):
    """Yield the post, then accessible replies newest-first, a single page in memory."""
    if request.original is not None or request.target.comment is not None:
        raise TGDLInputError("原帖＋全部评论需要频道原帖链接，不要填写评论链接或补充原帖")
    item = await resolve_link(client, request)
    if not item.channel.broadcast:
        raise TGDLInputError("请提供广播频道的原帖链接，而不是讨论组消息链接")
    from tgdl.link_album import iter_channel_album

    # Telegram albums are bounded; keep only the verified originals, never the whole thread.
    originals = []
    async for original in iter_channel_album(client, item, on_skip=on_skip):
        originals.append(original)
        yield original
    siblings = {o.message.id for o in originals}
    seen_roots = set()
    for original in originals:
        binding = await _discussion_binding(client, item.channel, original.message, siblings)
        if binding is None:
            continue
        group, root, original_mid = binding
        if (group.id, root) in seen_roots:
            continue
        seen_roots.add((group.id, root))
        origin = ThreadOrigin(original.message.id, original.message.grouped_id, root, original_mid)
        async for comment in _iter_replies(client, item.channel, group, origin, on_skip):
            yield comment


async def _iter_replies(client, source, group, origin, on_skip):
    root = origin.root
    offset = 0
    while True:
        page = await client(GetRepliesRequest(group, root, offset, None, 0, _PAGE, 0, root, 0))
        messages = getattr(page, "messages", None)
        if not isinstance(messages, (list, tuple)) or len(messages) > _PAGE:
            raise TGDLInputError("评论分页结果异常，未能确认已读完")
        # Check peer protection in freshly returned entities as well as the initial root.
        for entity in getattr(page, "chats", ()):
            if isinstance(entity, Channel) and entity.id in (source.id, group.id):
                _permitted(entity)
        if not messages:
            return
        # Some servers return a shorter-than-requested page or repeat the boundary
        # row. Neither proves EOF. Advance on text, deleted and service rows too.
        previous = offset or MAX_MESSAGE_ID + 1
        next_offset = previous
        for message in messages:
            mid = getattr(message, "id", None)
            if type(mid) is not int or not root < mid <= min(previous, MAX_MESSAGE_ID):
                raise TGDLInputError("评论分页编号异常，已停止，不能确认已读完")
            if mid == previous:
                continue
            previous = next_offset = mid
            if isinstance(message, (MessageEmpty, MessageService)):
                peer = getattr(message, "peer_id", None)
                if peer is not None and _channel_id(peer) != group.id:
                    raise TGDLInputError("评论分页返回了其他会话的消息，已停止")
                continue
            if not thread_member(message, group.id, root):
                raise TGDLInputError("无法验证分页消息属于本帖评论区，已停止")
            if message.noforwards:
                if on_skip is not None:
                    on_skip("评论开启了内容保护，已跳过")
                continue
            yield LinkedMedia(message, source, group.id, True, origin.forwarded_mid, origin)
        if next_offset == offset:
            raise TGDLInputError("评论分页未向前推进，已停止，不能确认已读完")
        offset = next_offset


async def refresh_thread_item(client, request, item):
    """Refresh only this comment, with the same source/album, marker, group and forward."""
    origin = item.thread_origin
    if origin is None or not item.comment or request.original or request.target.comment:
        raise TGDLInputError("缺少原帖评论的刷新信息")
    source = await _channel(client, item.channel.id)
    originals = {}
    for mid in dict.fromkeys((request.target.mid, origin.marker_mid, origin.forwarded_mid)):
        message = await _post(client, source, mid)
        if message.grouped_id != origin.album_grouped_id or (mid != request.target.mid and not message.grouped_id):
            raise TGDLInputError("原帖所属相册已变动，不能刷新这条评论")
        originals[mid] = message
    marker = originals[origin.marker_mid]
    binding = await _discussion_binding(client, source, marker, originals)
    if (binding is None or (binding[0].id, binding[1], binding[2]) != (
            item.peer, origin.root, origin.forwarded_mid)):
        raise TGDLInputError("原帖的关联讨论组或评论起点已改变，不能刷新这条评论")
    message = await _read_reply(client, source, binding[0], origin.root, item.message.id)
    return LinkedMedia(message, source, item.peer, True, origin.forwarded_mid, origin)
