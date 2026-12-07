import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace as NS

import pytest
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetHistoryRequest, GetRepliesRequest
from telethon.tl.types import (Channel, Message, MessageEmpty, MessageFwdHeader, MessageReplies,
                               MessageReplyHeader, PeerChannel)

from tgdl.errors import TGDLInputError
from tgdl.link_album import iter_album
from tgdl.message_links import MAX_MESSAGE_ID, LinkRequest

NOW = datetime(2026, 1, 3, tzinfo=timezone.utc)
POST = "https://t.me/example/102?single"
COMMENT = "https://t.me/example/102?comment=523"
DIRECT = "https://t.me/c/222/523"


def msg(mid, peer=111, *, grouped=77, reply=None, top=None, protected=False):
    header = MessageReplyHeader(reply_to_msg_id=reply, reply_to_top_id=top) if reply else None
    return Message(mid, PeerChannel(peer), NOW, "msg", grouped_id=grouped,
                   reply_to=header, noforwards=protected)


class Client:
    def __init__(self, private=False):
        self.source = Channel(111, "example", None, NOW, broadcast=True)
        self.group = Channel(222, "group", None, NOW, megagroup=True)
        self.post = msg(102)
        self.post.replies = MessageReplies(3, 1, comments=True, channel_id=self.group.id)
        self.root = msg(501, self.group.id, grouped=None)
        self.root.fwd_from = MessageFwdHeader(NOW, from_id=PeerChannel(111), channel_post=102)
        self.reply = msg(523, self.group.id, reply=501)
        self.direct = not private
        self.page = NS(messages=[], chats=[])
        self.calls = []

    async def get_entity(self, peer):
        if peer == "@example":
            return self.source
        if self.direct and peer == PeerChannel(222):
            return self.group
        raise ValueError("no direct group access")

    async def get_messages(self, peer, ids):
        if peer is self.source and ids == self.post.id:
            return self.post
        if self.direct and peer is self.group and ids == self.reply.id:
            return self.reply
        pytest.fail("Unexpected direct message lookup")

    async def __call__(self, req):
        self.calls.append(req)
        if isinstance(req, GetDiscussionMessageRequest):
            assert req.peer is self.source and req.msg_id == self.post.id
            return NS(messages=[self.root], chats=[self.group])
        if isinstance(req, GetRepliesRequest):
            assert req.peer is self.group and req.msg_id == self.root.id
            if req.limit == 1:
                return NS(messages=[self.reply])
            if req.add_offset:
                assert req.offset_id == self.reply.id
        else:
            assert isinstance(req, GetHistoryRequest)
            assert req.peer is self.source or self.direct and req.peer is self.group
        assert -req.limit < req.add_offset <= 0 and 20 <= req.limit <= 100
        if not req.add_offset:
            return NS(messages=[], chats=[])
        return self.page


def run(client, url=POST, origin="", **kwargs):
    async def collect():
        return [item async for item in iter_album(client, LinkRequest.parse(url, origin), **kwargs)]
    return asyncio.run(collect())


def test_group_in_visible_order_across_id_gaps_excludes_other_groups_and_peers():
    c = Client()
    # ID 700 is a nearby visible message despite a large gap in numeric IDs.
    c.page.messages = [msg(700), msg(691, grouped=19), msg(690, 999), MessageEmpty(689, PeerChannel(111)),
                       c.post, msg(100, protected=True), msg(97), msg(80, grouped=None)]
    skips = []
    items = run(c, on_skip=skips.append)
    assert [i.message.id for i in items] == [97, 102, 700]
    assert all(i.channel is c.source and i.peer == c.source.id and not i.comment for i in items)
    assert len(skips) == 1 and "100" in skips[0]
    assert len(c.calls) == 2 and c.calls[0].offset_id == 102
    assert c.calls[-1].offset_id == 80 and c.calls[-1].add_offset == 0


@pytest.mark.parametrize("query", ["", "?single"])
def test_one_item_when_post_has_no_group_id_no_neighbor_request(query):
    c = Client()
    c.post.grouped_id = None
    assert [x.message.id for x in run(c, "t.me/example/102" + query)] == [102]
    assert not c.calls


def test_direct_link_to_readable_group_album_uses_that_peer():
    c = Client()
    c.page.messages = [msg(524, 222), c.reply, msg(522, 333)]
    items = run(c, DIRECT)
    assert [(i.message.id, i.peer, i.comment) for i in items] == [(523, 222, False), (524, 222, False)]
    assert len(c.calls) == 2 and all(isinstance(q, GetHistoryRequest) for q in c.calls)


@pytest.mark.parametrize(("target", "origin"), [(COMMENT, ""), (DIRECT, POST)])
def test_comment_album_stays_within_thread_and_never_reads_group_history(target, origin):
    c = Client(private=True)
    c.page.messages = [msg(528, 222, reply=520, top=501), msg(525, 222, reply=499),
                       c.reply, msg(520, 222, reply=501), msg(415, 222, reply=501)]
    items = run(c, target, origin)
    assert [(i.message.id, i.peer, i.comment) for i in items] == [(520, 222, True), (523, 222, True), (528, 222, True)]
    assert all(i.channel is c.source and i.original_mid == 102 for i in items)
    assert isinstance(c.calls[-2], GetRepliesRequest) and c.calls[-2].offset_id == 523
    assert not any(isinstance(q, GetHistoryRequest) for q in c.calls)


def test_comment_missing_or_changed_anchor_not_returned_as_stale_member():
    c = Client(private=True)
    c.page.messages = [msg(523, 222, reply=501, grouped=3), msg(521, 222, reply=501)]
    with pytest.raises(TGDLInputError, match="重新确认"):
        run(c, COMMENT)


@pytest.mark.parametrize("mode", ["protected_anchor", "updated_channel_protection", "changed_album",
                                  "moved_peer", "duplicate", "malformed_page"])
def test_unconfirmed_or_protected_anchor_fails_before_emitting_any_member(mode):
    c = Client()
    anchor = msg(102)
    c.page.messages = [msg(101), anchor, msg(103)]
    if mode == "protected_anchor": anchor.noforwards = True
    elif mode == "updated_channel_protection":
        c.page.chats = [Channel(111, "example", None, NOW, broadcast=True, noforwards=True)]
    elif mode == "changed_album": anchor.grouped_id = 8
    elif mode == "moved_peer": anchor.peer_id = PeerChannel(444)
    elif mode == "duplicate": c.page.messages.append(msg(103))
    else: c.page = NS()
    async def first():
        return await anext(iter_album(c, LinkRequest.parse(POST)))
    with pytest.raises(TGDLInputError):
        asyncio.run(first())


def test_request_uses_max_telegram_mid_without_plus_one_overflow():
    c = Client()
    c.post.id = MAX_MESSAGE_ID
    c.page.messages = [c.post, msg(MAX_MESSAGE_ID - 1)]
    assert [i.message.id for i in run(c, f"t.me/example/{MAX_MESSAGE_ID}")] == [MAX_MESSAGE_ID - 1, MAX_MESSAGE_ID]
    assert c.calls[0].offset_id == MAX_MESSAGE_ID


class PagedClient(Client):
    """Apply offsets against visible rows before imposing an API short-page cap."""
    def __init__(self, history, cap, *, private=False):
        super().__init__(private=private)
        self.history = sorted(history, key=lambda m: m.id, reverse=True)
        self.cap = cap

    async def __call__(self, req):
        if (isinstance(req, GetDiscussionMessageRequest)
                or isinstance(req, GetRepliesRequest) and req.limit == 1):
            return await super().__call__(req)
        self.calls.append(req)
        start_older = sum(row.id >= req.offset_id for row in self.history)
        start = max(0, start_older + req.add_offset)
        stop = start + min(req.limit, self.cap)
        return NS(messages=self.history[start:stop], chats=[], count=len(self.history), inexact=True)


@pytest.mark.parametrize("cap", [1, 7, 20])
def test_short_centered_pages_may_stop_before_anchor_or_older_sibling(cap):
    rows = [msg(i, grouped=77 if i in (101, 102, 103) else 8) for i in range(82, 132)]
    c = PagedClient(rows, cap)
    assert [m.message.id for m in run(c)] == [101, 102, 103]
    assert c.calls[0].add_offset < 0 and all(q.add_offset == 0 for q in c.calls[1:])
    offsets = [q.offset_id for q in c.calls[1:]]
    assert offsets == sorted(set(offsets), reverse=True) and len(c.calls) <= 42


def test_short_centered_page_when_album_is_latest_picks_up_oldest_and_newest_members():
    rows = [msg(i, grouped=77) for i in (97, 100, 102, 104, 105)]
    c = PagedClient(rows, 2)
    assert [m.message.id for m in run(c)] == [97, 100, 102, 104, 105]
    assert c.calls[-1].offset_id == 97


def test_short_comment_album_pages_never_switch_to_unscoped_peer_history():
    rows = [msg(i, 222, grouped=77 if i in (522, 523, 524) else 8, reply=501) for i in range(502, 553)]
    c = PagedClient(rows, 5, private=True)
    assert [m.message.id for m in run(c, COMMENT)] == [522, 523, 524]
    assert all(isinstance(q, (GetDiscussionMessageRequest, GetRepliesRequest)) for q in c.calls)
    assert all(q.msg_id == c.root.id for q in c.calls if isinstance(q, GetRepliesRequest))


@pytest.mark.parametrize("mode", ["stall", "protection"])
def test_unverifiable_older_page_does_not_emit_even_the_anchor(mode):
    class BadPage(Client):
        async def __call__(self, req):
            if not req.add_offset:
                if mode == "stall":
                    return NS(messages=[self.post], chats=[])
                return NS(messages=[], chats=[Channel(111, "example", None, NOW, noforwards=True)])
            return await super().__call__(req)
    c = BadPage()
    c.page.messages = [c.post]

    async def first():
        return await anext(iter_album(c, LinkRequest.parse(POST)))

    with pytest.raises(TGDLInputError, match="没有向前推进|内容保护"):
        asyncio.run(first())
