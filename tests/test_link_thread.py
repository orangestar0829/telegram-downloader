import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace as NS

import pytest
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import (Channel, Message, MessageActionPinMessage, MessageEmpty, MessageFwdHeader,
                               MessageReplies, MessageReplyHeader, MessageService, PeerChannel)

from tgdl.errors import TGDLInputError
from tgdl.link_thread import iter_thread, thread_member
from tgdl.message_links import LinkRequest

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
SOURCE, GROUP, MID, ROOT = 23, 45, 33, 100
REQUEST = LinkRequest.parse("t.me/my_test/33")


def reply(mid, *, parent=ROOT, top=None, peer=GROUP):
    return Message(mid, PeerChannel(peer), NOW, "reply", reply_to=MessageReplyHeader(
        reply_to_msg_id=parent, reply_to_top_id=top))


class ThreadClient:
    def __init__(self):
        self.source = Channel(SOURCE, "channel", None, NOW, broadcast=True)
        self.group = Channel(GROUP, "group", None, NOW, megagroup=True)
        self.post = Message(MID, PeerChannel(SOURCE), NOW, "plain text with media in replies",
                            replies=MessageReplies(10, 1, comments=True, channel_id=GROUP))
        self.root = Message(ROOT, PeerChannel(GROUP), NOW, "root", fwd_from=MessageFwdHeader(
            NOW, from_id=PeerChannel(SOURCE), channel_post=MID))
        self.discussion = NS(chats=[self.source, self.group], messages=[self.post, self.root, reply(150)])
        self.pages = []
        self.offsets = []
        self.calls = []

    async def get_entity(self, key):
        assert key == "@my_test"  # no lookup/join of discussion group
        self.calls.append("entity")
        return self.source

    async def get_messages(self, chat, ids):
        assert chat is self.source and ids == MID
        self.calls.append("post")
        return self.post

    async def __call__(self, req):
        if isinstance(req, GetDiscussionMessageRequest):
            assert req.peer is self.source and req.msg_id == MID
            self.calls.append("bind")
            return self.discussion
        assert isinstance(req, GetRepliesRequest) and req.peer is self.group and req.msg_id == ROOT
        if req.limit == 1:
            assert req.min_id == 109 and req.offset_id == req.max_id == 111
        else:
            assert req.min_id == ROOT and not req.add_offset and 1 < req.limit <= 100
        self.offsets.append(req.offset_id)
        page = self.pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return NS(messages=page) if isinstance(page, list) else page


async def collect(c, request=REQUEST, **kwargs):
    return [i async for i in iter_thread(c, request, **kwargs)]


def test_thread_paginates_short_pages_in_thread_even_with_unrelated_replies_between_ids():
    c = ThreadClient()
    nested = reply(107, parent=105, top=ROOT)
    service = MessageService(104, PeerChannel(GROUP), NOW, action=MessageActionPinMessage())
    c.pages = [[reply(110), nested, MessageEmpty(106, None)], [reply(106), service, reply(103)], []]
    values = asyncio.run(collect(c))
    assert [(i.peer, i.message.id, i.comment, i.channel.id) for i in values] == [
        (SOURCE, MID, False, SOURCE), (GROUP, 110, True, SOURCE), (GROUP, 107, True, SOURCE),
        (GROUP, 103, True, SOURCE)]
    assert c.offsets == [0, 106, 103] and not c.pages
    assert c.calls == ["entity", "post", "bind"]


def test_thread_pulls_lazily_and_generator_close_makes_no_more_calls():
    c = ThreadClient()
    c.pages = [[reply(110)], [reply(109)]]

    async def read():
        values = iter_thread(c, REQUEST)
        assert (await anext(values)).message is c.post
        assert c.calls == ["entity", "post"]
        assert (await anext(values)).message.id == 110
        await values.aclose()
    asyncio.run(read())
    assert c.offsets == [0]


def test_protected_reply_never_yielded_and_does_not_hide_later_replies():
    c = ThreadClient()
    protected = reply(106)
    protected.noforwards = True
    c.pages = [[protected, reply(105)], []]
    skips = []
    assert [v.message.id for v in asyncio.run(collect(c, on_skip=skips.append))] == [MID, 105]
    assert len(skips) == 1


@pytest.mark.parametrize("where", ["root", "group", "post", "source", "page_chat"])
def test_protected_sources_never_yield_comment(where):
    c = ThreadClient()
    if where == "page_chat":
        updated = Channel(GROUP, "group", None, NOW, megagroup=True, noforwards=True)
        c.pages = [NS(chats=[updated], messages=[reply(106)])]
    else:
        getattr(c, where).noforwards = True
    seen = []

    async def run():
        async for item in iter_thread(c, REQUEST):
            seen.append(item)
    with pytest.raises(TGDLInputError, match="保护"):
        asyncio.run(run())
    assert not any(i.comment for i in seen)


@pytest.mark.parametrize("change", ["source", "origin", "group", "multiple", "protected", "channel_id"])
def test_malformed_forward_binding_is_not_treated_as_zero_replies(change):
    c = ThreadClient()
    if change == "source":
        c.root.fwd_from.from_id = PeerChannel(9900)
    elif change == "origin":
        c.root.fwd_from.channel_post = 999
    elif change == "group":
        c.root.peer_id = PeerChannel(300)
    elif change == "multiple":
        c.discussion.messages.append(c.root)
    elif change == "protected":
        c.group.noforwards = True
    elif change == "channel_id":
        c.post.replies.channel_id = None
    with pytest.raises(TGDLInputError):
        asyncio.run(collect(c))
    assert not c.offsets


@pytest.mark.parametrize("bad", [
    None, [reply(110), reply(120)], [reply(90)], [reply(2**31)], [reply(120, peer=999)],
    [reply(120, parent=115, top=114)], [reply(120, parent=115)], [MessageEmpty(120, PeerChannel(999))],
])
def test_malformed_page_cannot_be_reported_as_finished(bad):
    c = ThreadClient()
    c.pages = [NS(messages=bad)]
    with pytest.raises(TGDLInputError):
        asyncio.run(collect(c))
    assert c.offsets == [0]


def test_repeating_offset_is_not_quietly_treated_as_end():
    c = ThreadClient()
    c.pages = [[reply(110)], [reply(110)]]
    with pytest.raises(TGDLInputError, match="推进"):
        asyncio.run(collect(c))
    assert c.offsets == [0, 110]


@pytest.mark.parametrize("marker", [None, MessageReplies(0, 1)])
def test_no_advertised_discussion_still_returns_original(marker):
    c = ThreadClient()
    c.post.replies = marker
    assert [v.message for v in asyncio.run(collect(c))] == [c.post]
    assert c.calls == ["entity", "post"] and not c.offsets


@pytest.mark.parametrize("link,parent", [("t.me/my_test/33?comment=110", ""), ("t.me/c/45/110", "t.me/my_test/33")])
def test_reply_link_not_silently_expanded_into_all_comments(link, parent):
    c = ThreadClient()
    with pytest.raises(TGDLInputError, match="频道原帖"):
        asyncio.run(collect(c, LinkRequest.parse(link, parent)))
    assert not c.calls


def test_direct_group_post_is_not_a_channel_post():
    c = ThreadClient()
    c.source.broadcast = False
    c.source.megagroup = True
    with pytest.raises(TGDLInputError, match="广播频道"):
        asyncio.run(collect(c))
    assert not c.offsets


def test_direct_headers_with_foreign_reply_are_not_trusted():
    other = reply(110)
    other.reply_to.reply_to_peer_id = PeerChannel(987)
    assert not thread_member(other, GROUP, ROOT)
    other.reply_to.reply_to_top_id = ROOT
    assert thread_member(other, GROUP, ROOT)
    other.reply_to = None
    assert not thread_member(other, GROUP, ROOT)


def test_read_error_after_post_remains_a_failure_not_no_comments():
    c = ThreadClient()
    c.pages = [[reply(105)], OSError("connection failed")]
    with pytest.raises(OSError, match="connection failed"):
        asyncio.run(collect(c))
    assert c.offsets == [0, 105]


def test_original_album_with_button_on_verified_sibling_uses_its_thread_and_refresh_id():
    from telethon.tl.functions.messages import GetHistoryRequest

    class AlbumClient(ThreadClient):
        def __init__(self):
            super().__init__()
            self.post.grouped_id = 999
            self.sibling = Message(MID + 1, PeerChannel(SOURCE), NOW, "sibling", grouped_id=999,
                                   replies=self.post.replies)
            self.stranger = Message(MID + 2, PeerChannel(SOURCE), NOW, "neighbor", grouped_id=123,
                                    replies=self.post.replies)
            self.post.replies = None
            self.root.fwd_from.channel_post = self.sibling.id

        async def __call__(self, req):
            if isinstance(req, GetHistoryRequest):
                assert req.peer is self.source
                if req.offset_id != MID or req.add_offset == 0:
                    return NS(messages=[], chats=[])
                return NS(messages=[self.stranger, self.sibling, self.post], chats=[self.source])
            if isinstance(req, GetDiscussionMessageRequest):
                assert req.msg_id == self.sibling.id
                return self.discussion
            return await super().__call__(req)

    c = AlbumClient()
    c.pages = [[reply(110), reply(109)], []]
    got = asyncio.run(collect(c))
    assert [(x.message.id, x.original_mid) for x in got] == [
        (MID, None), (MID + 1, None), (110, MID + 1), (109, MID + 1)]
    assert c.offsets == [0, 109]


def test_visible_siblings_that_share_the_same_root_do_not_duplicate_replies(monkeypatch):
    from tgdl import link_album
    from tgdl.message_links import LinkedMedia

    class SharedClient(ThreadClient):
        async def __call__(self, req):
            if isinstance(req, GetDiscussionMessageRequest):
                assert req.msg_id in (MID, MID + 1)
                return self.discussion
            return await super().__call__(req)
    c = SharedClient()
    sibling = Message(MID + 1, PeerChannel(SOURCE), NOW, "sibling", grouped_id=999, replies=c.post.replies)
    c.post.grouped_id = 999

    async def album(client, anchor, **kwargs):
        yield anchor
        yield LinkedMedia(sibling, c.source, SOURCE, False)
    monkeypatch.setattr(link_album, "iter_channel_album", album)
    c.pages = [[reply(110)], []]
    got = asyncio.run(collect(c))
    assert [x.message.id for x in got] == [MID, MID + 1, 110]
    assert got[-1].original_mid == MID and c.offsets == [0, 110]


@pytest.mark.parametrize("page,individual", [
    ([], True), ([MessageEmpty(110, None)], True), ([MessageEmpty(110, PeerChannel(9876))], False),
    ([reply(110, peer=9876)], False), ([reply(109)], False), ([reply(110, parent=109)], False),
    (None, False), ([reply(110), reply(110)], False)])
def test_only_known_missing_reply_is_an_individual_refresh_failure(page, individual):
    from tgdl.message_links import LinkedItemUnavailable, resolve_link

    c = ThreadClient()
    c.pages = [NS(messages=page)]
    with pytest.raises(TGDLInputError) as err:
        asyncio.run(resolve_link(c, LinkRequest.parse("t.me/my_test/33?comment=110")))
    assert isinstance(err.value, LinkedItemUnavailable) == individual


@pytest.mark.parametrize("request_url,local", [
    ("t.me/my_test/33?comment=110", False), ("t.me/my_test/33", True)])
@pytest.mark.parametrize("missing", [True, False])
def test_missing_or_protected_original_is_fatal_for_its_thread_but_local_for_itself(request_url, local, missing):
    from tgdl.message_links import LinkedItemUnavailable, resolve_link

    c = ThreadClient()
    if missing:
        c.post = None
    else:
        c.post.noforwards = True
    with pytest.raises(TGDLInputError) as err:
        asyncio.run(resolve_link(c, LinkRequest.parse(request_url)))
    assert isinstance(err.value, LinkedItemUnavailable) == local


def test_exact_protected_reply_is_local_failure_but_changed_group_permission_is_fatal():
    from tgdl.message_links import LinkedItemUnavailable, resolve_link

    c = ThreadClient()
    protected = reply(110)
    protected.noforwards = True
    c.pages = [[protected]]
    target = LinkRequest.parse("t.me/my_test/33?comment=110")
    with pytest.raises(LinkedItemUnavailable):
        asyncio.run(resolve_link(c, target))
    group = Channel(GROUP, "group", None, NOW, megagroup=True, noforwards=True)
    c.pages = [NS(messages=[], chats=[group])]
    with pytest.raises(TGDLInputError) as err:
        asyncio.run(resolve_link(c, target))
    assert type(err.value) is TGDLInputError


@pytest.mark.parametrize("changed", [None, "root", "forward", "album", "permission"])
def test_expired_reference_on_sibling_forward_rechecks_binding_and_saves_only_original_reply(
    changed, tmp_path, monkeypatch
):
    from contextlib import closing
    from pathlib import Path

    from telethon.errors import FileReferenceExpiredError
    from telethon.tl.functions.messages import GetHistoryRequest
    from telethon.tl.types import Document, MessageMediaDocument

    from tgdl import link_download as ld
    from tgdl.history import DownloadHistory
    from tgdl.slots import SlotCoordinator

    class Client(ThreadClient):
        def __init__(self):
            super().__init__()
            self.post.grouped_id = 99  # advertises the comment button
            self.sibling = Message(MID + 1, PeerChannel(SOURCE), NOW, "sibling without button", grouped_id=99)
            self.root.fwd_from.channel_post = self.sibling.id
            self.comment = reply(110)
            self.downloads = []
            self.exact_requests = []
            self.comment.media = self.media(b"old")
            self.binds = 0

        @staticmethod
        def media(ref):
            return MessageMediaDocument(document=Document(123, 1, ref, NOW, "video/mp4", 4, 1, []))

        async def get_entity(self, key):
            assert key in ("@my_test", PeerChannel(SOURCE))
            return self.source

        async def get_messages(self, chat, ids):
            assert chat is self.source  # must never read a reply directly by group ID
            return {MID: self.post, MID + 1: self.sibling}[ids]

        async def __call__(self, req):
            if isinstance(req, GetHistoryRequest):
                assert req.peer is self.source
                if req.offset_id != MID or req.add_offset == 0:
                    return NS(messages=[], chats=[])
                return NS(messages=[self.sibling, self.post])
            if isinstance(req, GetDiscussionMessageRequest):
                self.binds += 1
                assert req.peer is self.source and req.msg_id == self.post.id
                return self.discussion
            assert isinstance(req, GetRepliesRequest) and req.peer is self.group and req.msg_id == ROOT
            if req.limit == 1:
                self.exact_requests.append((req.offset_id, req.min_id, req.max_id))
                return NS(messages=[self.comment])
            return NS(messages=[self.comment] if req.offset_id == 0 else [])

        async def download_media(self, target, *, file, progress_callback):
            self.downloads.append(target.document.file_reference)
            if len(self.downloads) == 1:
                self.comment.media = self.media(b"fresh")
                if changed == "root":
                    self.root.id += 1
                elif changed == "forward":
                    self.root.fwd_from.channel_post = self.post.id
                elif changed == "album":
                    self.sibling.grouped_id += 1
                elif changed == "permission":
                    self.group.noforwards = True
                raise FileReferenceExpiredError(request=None)
            Path(file).write_bytes(b"abcd")
            return str(file)

    db = tmp_path / "history.db"
    monkeypatch.setattr(ld, "DownloadHistory", lambda: DownloadHistory(db))
    c = Client()
    settings = NS(download_dir=tmp_path / "out", media_concurrency=1, chunk_concurrency=1,
                  media_retries=0, temp_download_dir=None)

    async def run():
        return await ld.save_link(c, REQUEST, account="B", settings=settings, kinds={"video"},
                                  slots=SlotCoordinator(), on_saved=lambda detail: None,
                                  on_progress=None, scope="thread")
    if changed:
        with pytest.raises(TGDLInputError):
            asyncio.run(run())
        assert c.downloads == [b"old"] and not c.exact_requests
    else:
        outcome = asyncio.run(run())
        assert "保存 1 个" in outcome and c.downloads == [b"old", b"fresh"]
        assert c.exact_requests == [(111, 109, 111)] and c.binds == 2
    with closing(DownloadHistory(db)) as h:
        assert h.contains(GROUP, 110) == (not changed) and not h.active_claims()
