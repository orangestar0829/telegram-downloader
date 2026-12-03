"""Optional scheduled discovery of media in verified broadcast comment threads."""
from __future__ import annotations

from datetime import datetime, timezone

from telethon import utils
from telethon.errors import MessageIdInvalidError, MsgIdInvalidError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetDiscussionMessageRequest
from telethon.tl.types import Channel, PeerChannel

from tgdl.downloader import DownloadStats, monitor_media
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.realtime import resolve_realtime_peer


def monitor_rows(rows, bindings=None):
    """Derive scheduled comment lanes, without persisting them or reserving live slots."""
    result = []
    for row in rows:
        result.append(row)
        if row.get("include_comments") is not True:
            continue
        # The enrollment token prevents stale group/queue associations after an edit.
        key = f"comments:{row.get('comments_epoch', 'initial')}:{row['target']}"
        source, group = (bindings or {}).get(key, (None, None))
        result.append({**row, "target": key, "comment_parent": row["target"],
                       "expected_source": row.get("peer_id"), "source_peer": source,
                       "peer_id": group, "mode": "scheduled", "direction": "oldest",
                       "name": f"{row.get('name') or row['target']}（评论）"})
    return result


def route_key(item, account_id, source):
    return f"comments/{account_id}/{source}/{item.get('comments_epoch', 'initial')}"


def route_filter(item, account_id):
    if "comment_parent" not in item:
        return {}
    return {"comment_route": route_key(item, account_id, item["source_peer"])}


async def discussion_group(client, item):
    # Use only an already-joined source and read-only RPCs; never import an invite.
    source = await resolve_realtime_peer(client, item["comment_parent"],
                                         expected_peer_id=item.get("expected_source"))
    if not source.broadcast:
        raise ValueError("评论监控仅适用于有讨论组的广播频道")
    full = await client(GetFullChannelRequest(source))
    gid = getattr(full.full_chat, "linked_chat_id", None)
    if not gid:
        raise ValueError("频道没有关联讨论组")
    group = next((x for x in full.chats if isinstance(x, Channel) and x.id == gid), None)
    if group is None or group.min:
        group = await client.get_entity(PeerChannel(gid))
    if not isinstance(group, Channel) or group.id != gid or not group.megagroup:
        raise ValueError("无法确认频道关联的讨论组")
    return source, group


async def transfer_group(client, item, expected_group):
    source, group = await discussion_group(client, item)
    if group.id != expected_group or source.id != item.get("source_peer"):
        raise ValueError("关联讨论组已变动，等待下次评论扫描")
    return group


def channel_id(peer):
    return peer.channel_id if isinstance(peer, PeerChannel) else None


async def is_comment(client, source, group, message, verified):
    reply = getattr(message, "reply_to", None)
    if (channel_id(getattr(message, "peer_id", None)) != group.id or not reply
            or (getattr(reply, "reply_to_peer_id", None) is not None
                and channel_id(reply.reply_to_peer_id) != group.id)):
        return False
    root_id = getattr(reply, "reply_to_top_id", None) or getattr(reply, "reply_to_msg_id", None)
    if not root_id or root_id >= message.id:
        return False
    if root_id not in verified:
        root = await client.get_messages(group, ids=root_id)
        forward = getattr(root, "fwd_from", None)
        post = getattr(forward, "channel_post", None)
        matches = False
        if (post and getattr(root, "id", None) == root_id
                and channel_id(getattr(root, "peer_id", None)) == group.id
                and channel_id(getattr(forward, "from_id", None)) == source.id):
            try:
                discussion = await client(GetDiscussionMessageRequest(source, post))
            except (MsgIdInvalidError, MessageIdInvalidError):
                pass  # Post deleted or it has no accessible discussion.
            else:
                root = discussion.messages[-1] if discussion.messages else None
                matches = (getattr(root, "id", None) == root_id
                           and channel_id(getattr(root, "peer_id", None)) == group.id)
        verified[root_id] = matches
    return verified[root_id]


async def scan_comments(client, *, item, bind, types, slice_size=20, match_limit=20,
                        account_id="default", stop_event=None, should_pause=None):
    """Advance an account+enrollment cursor by discussion-group message ID, not post ID."""
    def interrupted():
        return ((stop_event is not None and stop_event.is_set())
                or (should_pause is not None and should_pause()))

    def paused():
        stats = DownloadStats()
        stats.more_pending = stats.scan_paused = True
        return stats

    if slice_size < 1 or match_limit < 1:
        raise ValueError("评论扫描数量必须为正数")
    if interrupted():
        return paused()
    source, group = await discussion_group(client, item)
    if interrupted():
        return paused()
    bind(source.id, group.id)
    route = route_key(item, account_id, source.id)
    history = DownloadHistory()
    try:
        completed, upper, cursor, _ = history.scan_state(group.id, account_id=route)
        if not upper:
            async for msg in client.iter_messages(group, limit=1):
                upper = msg.id
                break
        if interrupted():
            return paused()
        stats = DownloadStats()
        stats.scan_upper = upper
        initialized = bool(history.scan_media_types(group.id, account_id=route))
        since = item.get("comments_since")
        if initialized and not cursor and upper <= completed:
            stats.scan_completed = completed
            return stats
        if not initialized and since:
            # One reverse-chronological RPC gives an exact ID boundary before the
            # enrollment second. Never walk through years of unrelated discussion.
            before = datetime.fromtimestamp(since, timezone.utc)
            async for previous in client.iter_messages(group, limit=1, offset_date=before):
                completed = previous.id
                break
        elif not initialized:
            completed = upper  # Legacy/hand-edited config: baseline at first poll.
        seen, verified = [], {}
        last = cursor or completed
        if upper > last:
            async for msg in client.iter_messages(group, reverse=True, min_id=last,
                                                  max_id=upper + 1, limit=slice_size):
                if interrupted():
                    return paused()
                stats.scanned_messages += 1
                last = msg.id
                stats.first_message_id = stats.first_message_id or last
                stats.last_message_id = last
                media = monitor_media(msg, types)
                if not media or not await is_comment(client, source, group, msg, verified):
                    continue
                stats.matched += 1
                if history.contains(group.id, last):
                    stats.skipped += 1
                else:
                    seen.append(PendingMedia(group.id, last, str(utils.get_peer_id(group)),
                                             group.title, *media))
                if stats.matched >= match_limit:
                    break
        if interrupted():
            return paused()
        done = (last >= upper
                or (stats.scanned_messages < slice_size and stats.matched < match_limit))
        stats.scan_completed = max(completed, upper) if done else completed
        stats.queued = history.commit_scan_batch(
            group.id, seen, completed=stats.scan_completed, upper=0 if done else upper,
            cursor=0 if done else last, direction="oldest", media_types="comments",
            account_id=route, comment_route=route,
        )
        stats.more_pending = not done
        return stats
    finally:
        history.close()
