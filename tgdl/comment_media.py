"""Optional scheduled discovery of media in verified broadcast comment threads."""
from __future__ import annotations

from dataclasses import replace
import time

from telethon import utils
from telethon.errors import (
    ChannelPrivateError, FloodPremiumWaitError, FloodWaitError, MessageIdInvalidError,
    MsgIdInvalidError,
)
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import Channel, Message, MessageEmpty, MessageService, PeerChannel

from tgdl.disk_probe import finish_file_write
from tgdl.downloader import DownloadStats, manual_history_scope, monitor_media
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.realtime import resolve_realtime_peer
from tgdl.link_thread import thread_member
from tgdl.message_links import MAX_MESSAGE_ID, LinkedItemUnavailable, _read_reply


class _InvalidCommentThread(ValueError):
    """A per-post response whose discussion route or page is unsafe to use."""


_UNREADABLE_THREAD_ERRORS = (
    ChannelPrivateError, MessageIdInvalidError, MsgIdInvalidError,
)
_DEFER_THREAD_ERRORS = (*_UNREADABLE_THREAD_ERRORS, _InvalidCommentThread)
_MISSING_REPLY_ERRORS = (*_UNREADABLE_THREAD_ERRORS, LinkedItemUnavailable)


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
                       "source_name": row.get("name"),
                       "peer_id": group, "mode": "scheduled",
                       "name": f"{row.get('name') or row['target']}（评论）"})
    return result


def progress_source(source, item) -> str | None:
    """Display the verified broadcast, never an unrelated shared queue row's group title."""
    for value in (getattr(source, "title", None), item.get("source_name")):
        if value and (title := " ".join(value.splitlines()).strip()):
            return f"{title}（评论）"
    return None  # Keep the existing discussion-ID label.


def route_key(item, account_id, source):
    kinds = ",".join(sorted(k.strip() for k in item.get("types", "photo,video").split(",") if k.strip()))
    return f"comments-v2/{account_id}/{source}/{item.get('comments_epoch', 'initial')}/{kinds}"


def route_filter(item, account_id):
    if "comment_parent" not in item:
        return {}
    return {"comment_route": route_key(item, account_id, item["source_peer"])}


def directly_reserved(item, peer, reserved):
    """A group listener owns direct group jobs, not historical replies found through a post."""
    return peer in reserved and "comment_parent" not in (item or {})


def scan_retry_delay(exc):
    if isinstance(exc, (FloodWaitError, FloodPremiumWaitError)):
        return max(60, int(exc.seconds))
    return 60


def channel_id(peer):
    return peer.channel_id if isinstance(peer, PeerChannel) else None


async def discussion_group(client, item):
    source = await resolve_realtime_peer(client, item["comment_parent"],
                                         expected_peer_id=item.get("expected_source"))
    if not source.broadcast:
        raise ValueError("评论监控仅适用于广播频道")
    full = await client(GetFullChannelRequest(source))
    group_id = getattr(full.full_chat, "linked_chat_id", None)
    if not group_id:
        raise ValueError("频道没有关联讨论组")
    # The linked group may not be independently readable or resolvable.
    return source, group_id


async def resolve_thread(client, source, group_id, post):
    if getattr(source, "noforwards", False):
        return None
    discussion = await client(GetDiscussionMessageRequest(source, post))
    roots = [m for m in discussion.messages
             if isinstance(m, Message) and m.date is not None and 0 < m.id <= MAX_MESSAGE_ID
             and channel_id(getattr(m, "peer_id", None)) == group_id
             and getattr(getattr(m, "fwd_from", None), "channel_post", None) == post
             and channel_id(getattr(getattr(m, "fwd_from", None), "from_id", None)) == source.id]
    if not roots:
        return None
    if len(roots) != 1:
        raise _InvalidCommentThread("无法唯一确认原帖的评论线程")
    group = next((c for c in discussion.chats if isinstance(c, Channel)
                  and c.id == group_id and c.megagroup), None)
    if group is None:
        raise _InvalidCommentThread("原帖评论线程缺少关联讨论组")
    if (getattr(roots[0], "noforwards", False) or
        any(getattr(c, "noforwards", False) for c in discussion.chats
            if isinstance(c, Channel) and c.id in (source.id, group_id))):
        return None
    return group, roots[0].id


async def transfer_comment(client, history, item, account_id, expected_group, mid):
    source, group_id = await discussion_group(client, item)
    if group_id != expected_group or source.id != item.get("source_peer"):
        raise ValueError("关联讨论组已变动，等待下次评论扫描")
    post = await finish_file_write(history.comment_parent_post, route_key(item, account_id, source.id),
                                   group_id, mid)
    if post is None:
        return source, None
    try:
        thread = await resolve_thread(client, source, group_id, post)
        if thread is None:
            return source, None
        group, root = thread
        if mid <= root:
            return source, None
        msg = await _read_reply(client, source, group, root, mid)
    except _MISSING_REPLY_ERRORS:
        return source, None
    return source, msg


async def _discover_posts(client, source, state, slice_size, *, newest, interrupted):
    """Fetch at most one source page, preserving every still-unscanned interval."""
    # Legacy state only knows the covered lower prefix. The first descending
    # page snapshots existing history; future posts above it use their own wave.
    snapshot = newest and not state.latest
    historical = state.historical_before and (not newest or state.cycle % 2 == 1)
    # A large descending live wave has a fixed upper bound. Occasionally
    # admit the newest arrivals above it without advancing any coverage:
    # the regular waves will still register everything between those posts.
    peek = newest and state.live_upper and state.cycle % 4 == 0
    if peek:
        lower, before = state.live_upper, 0
    elif historical:
        lower, before = state.discovered, state.historical_before
    else:
        lower, before = state.latest or state.discovered, state.live_before

    posts = []
    if lower < MAX_MESSAGE_ID and (not before or before > lower + 1):
        async for msg in client.iter_messages(source, reverse=not newest, min_id=lower,
                                              max_id=before, limit=slice_size):
            if interrupted():
                return None
            mid = msg.id
            if (not lower < mid <= MAX_MESSAGE_ID or (before and mid >= before)
                    or (posts and (mid >= posts[-1] if newest else mid <= posts[-1]))):
                raise ValueError("频道原帖扫描未向前推进")
            posts.append(mid)
    if interrupted():
        return None

    changed = replace(state, cycle=state.cycle + 1)
    if peek:
        return posts, changed
    if snapshot:
        if posts:
            changed = replace(changed, latest=posts[0], historical_before=posts[-1])
    elif historical:
        # Switching direction merely changes which side of the same gap
        # shrinks. Do not discard the other side's boundary or registered posts.
        if posts:
            changed = (replace(changed, historical_before=posts[-1]) if newest else
                       replace(changed, discovered=posts[-1]))
        else:
            changed = replace(changed, historical_before=0)
    elif changed.live_upper:
        if not posts:
            changed = replace(changed, latest=changed.live_upper, live_upper=0, live_before=0)
        elif newest:
            changed = replace(changed, live_before=posts[-1])
        else:
            changed = replace(changed, latest=posts[-1])
    elif posts:
        if newest:
            changed = replace(changed, live_upper=posts[0], live_before=posts[-1])
        elif changed.latest:
            changed = replace(changed, latest=posts[-1])
        else:
            changed = replace(changed, discovered=posts[-1])

    # Bounds are exclusive on both sides. If there are no possible IDs between
    # them, complete the interval without an extra RPC (including MAX_INT).
    if changed.live_upper and changed.live_before <= changed.latest + 1:
        changed = replace(changed, latest=changed.live_upper, live_upper=0, live_before=0)
    if changed.historical_before and changed.historical_before <= changed.discovered + 1:
        changed = replace(changed, historical_before=0)
    if not changed.historical_before and changed.latest:
        changed = replace(changed, discovered=changed.latest)
    return posts, changed


async def _choose_thread(history, state, now, *, newest, cycle):
    # Due/partially scanned threads get a bounded share even when every source
    # page registers more virgin threads. Newest-first also yields one turn to
    # old waiters, so an actively posting channel cannot continuously overtake
    # them. Use the persisted cycle so repeated restarts don't starve either.
    turn = cycle % 4
    if turn == 2 or (newest and turn == 3):
        waiting = await finish_file_write(history.due_comment_thread, state, now,
                                          revisit=turn == 2, old_waiter=turn == 3)
        if waiting is not None:
            return waiting
    return await finish_file_write(history.due_comment_thread, state, now, newest=newest)


async def scan_comments(client, *, item, bind, types, slice_size=20, match_limit=20,
                        account_id="default", stop_event=None, should_pause=None):
    """Discover every original post and independently page its authorized replies."""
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
    source, group_id = await discussion_group(client, item)
    if interrupted():
        return paused()
    bind(source.id, group_id)
    stats = DownloadStats()
    if getattr(source, "noforwards", False):
        return stats
    # Group identity is part of discovery state: relinking must not reuse old
    # cursors; queued work stays tied to its actual discussion peer.
    route = route_key(item, account_id, source.id)
    state = f"{route}/group/{group_id}"
    # SQLite may wait for another process or a slow disk. Drain in-flight work
    # before closing the connection, including when the scanner is cancelled.
    async with manual_history_scope(DownloadHistory, offload=True) as history:
        newest = item.get("direction", "newest") == "newest"
        discovered = await finish_file_write(history.comment_discovery, state)
        if interrupted():
            return paused()
        page = await _discover_posts(client, source, discovered, slice_size,
                                     newest=newest, interrupted=interrupted)
        if page is None:
            return paused()
        posts, updated = page
        if not await finish_file_write(history.register_comment_posts, state, posts,
                                       previous=discovered, state=updated):
            stats.more_pending = True
            return stats
        now = time.time()
        thread = await _choose_thread(history, state, now, newest=newest,
                                      cycle=0 if newest and posts and not discovered.latest else discovered.cycle)
        if interrupted():
            return paused()
        if thread:
            post, completed, upper, offset = thread
            next_poll = now + max(60, 60 * int(item.get("minutes", 5)))
            try:
                root = await resolve_thread(client, source, group_id, post)
                if interrupted():
                    return paused()
                if root is not None:
                    group, root_id = root
                    limit = min(slice_size, match_limit)
                    response = await client(GetRepliesRequest(
                        group, root_id, offset, None, 0, limit, upper + 1 if 0 < upper < MAX_MESSAGE_ID else 0,
                        completed, 0,
                    ))
                    if interrupted():
                        return paused()
                    if any(getattr(c, "noforwards", False) for c in getattr(response, "chats", ())
                           if isinstance(c, Channel) and c.id in (source.id, group_id)):
                        raise _InvalidCommentThread("评论来源已开启内容保护")
                    rows = sorted(response.messages, key=lambda msg: msg.id, reverse=True)
                    if any((offset and msg.id >= offset) or msg.id <= completed
                           or (upper and msg.id > upper) for msg in rows):
                        raise _InvalidCommentThread("评论分页超出扫描边界")
                    upper = upper or (rows[0].id if rows else completed)
                    seen = []
                    for msg in rows:
                        stats.scanned_messages += 1
                        if isinstance(msg, (MessageEmpty, MessageService)):
                            peer = getattr(msg, "peer_id", None)
                            if peer is not None and channel_id(peer) != group_id:
                                raise _InvalidCommentThread("评论分页返回了其他会话")
                            continue
                        if not thread_member(msg, group_id, root_id):
                            raise _InvalidCommentThread("无法验证分页消息属于原帖评论区")
                        if getattr(msg, "noforwards", False):
                            continue
                        media = monitor_media(msg, types)
                        if not media:
                            continue
                        stats.matched += 1
                        seen.append(PendingMedia(group_id, msg.id, str(utils.get_peer_id(group)),
                                                 source.title, *media))
                    more = bool(rows)
                    # Store the lookup route and the thread cursor atomically.
                    stats.queued, stats.skipped = await finish_file_write(
                        _commit_media, history, route, post, seen, state=state, completed=completed if more else upper,
                        upper=upper if more else 0, offset=rows[-1].id if more else 0,
                        due=now if more else next_poll,
                    )
                else:
                    await finish_file_write(_defer_thread, history, route, state, thread, next_poll)
            except _DEFER_THREAD_ERRORS:
                # Continue with other threads; do not advance this thread's floor.
                await finish_file_write(_defer_thread, history, route, state, thread, next_poll)
        stats.more_pending = (bool(updated.historical_before or updated.live_upper or len(posts) >= slice_size)
                              or await finish_file_write(history.due_comment_thread, state, now) is not None)
        return stats


def _commit_media(history, route, post, items, **cursor):
    # One worker handoff per page, not per reply; the final enqueue rechecks
    # the shared history atomically so a concurrent link download still wins.
    remaining = [item for item in items if not history.contains(item.peer_id, item.message_id)]
    return history.commit_comment_page(route, post, remaining, **cursor), len(items) - len(remaining)


def _defer_thread(history, route, state, thread, next_poll):
    post, completed, upper, offset = thread
    history.commit_comment_page(route, post, [], state=state, completed=completed,
                                upper=upper, offset=offset, due=next_poll)
