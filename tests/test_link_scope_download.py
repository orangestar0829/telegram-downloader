import asyncio
from contextlib import closing
from datetime import datetime, timezone
import errno
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from telethon.errors import ChannelPrivateError, FileReferenceExpiredError, FloodWaitError
from telethon.tl.types import Channel, Document, Message, MessageMediaDocument, PeerChannel

from tgdl import link_download as ld
from tgdl.errors import TGDLInputError
from tgdl.history import DownloadHistory
from tgdl.message_links import LinkedMedia, LinkRequest
from tgdl.slots import SlotCoordinator, make_plan


NOW = datetime(2026, 1, 2, tzinfo=timezone.utc)
POST = LinkRequest.parse("t.me/source/8?single")


class Client:
    def __init__(self):
        self.channel = Channel(222, "source", None, NOW, broadcast=True)
        self.taken = []

    def item(self, mid, *, comment=True, text=False):
        peer = 333 if comment else self.channel.id
        media = None if text else MessageMediaDocument(
            document=Document(mid, 1, b"reference", NOW, "video/mp4", 4, 1, []))
        return LinkedMedia(Message(mid, PeerChannel(peer), NOW, "", media=media),
                           self.channel, peer, comment)

    async def download_media(self, target, *, file, progress_callback):
        self.taken.append(target)
        Path(file).write_bytes(b"1234")
        return str(file)


def setup_transfer(monkeypatch, tmp_path):
    path = tmp_path / "history.db"
    monkeypatch.setattr(ld, "DownloadHistory", lambda: DownloadHistory(path))
    settings = NS(download_dir=tmp_path/"out",temp_download_dir=None, media_concurrency=1,
                  media_retries=0,chunk_concurrency=1)
    logs = []
    args = dict(account="A",settings=settings,scope="thread",kinds={"video"},
                slots=SlotCoordinator(),on_saved=lambda text: logs.append(text),
                on_status=logs.append,on_progress=None)
    return path, logs, args


def test_thread_text_anchor_filters_held_completed_and_zero_replay(tmp_path,monkeypatch):
    db, logs, args = setup_transfer(monkeypatch,tmp_path)
    c = Client()
    async def rows(client, request, *, on_skip):
        yield c.item(8,comment=False,text=True)
        on_skip("保护")
        for i in (31,30,29):
            yield c.item(i)
    monkeypatch.setattr(ld,"iter_thread",rows)
    with closing(DownloadHistory(db)) as h:
        h.hold_monitor_file(333,30,allow_unqueued=True)
    result = asyncio.run(ld.save_link(c,POST,**args))
    assert "已查看 5 条，保存 2 个，跳过 3 条，失败 0 个" in result
    assert len(c.taken)==2 and len([x for x in logs if "[下载完成]" in x])==2
    with closing(DownloadHistory(db)) as h:
        assert h.contains(333,31) and h.contains(333,29)
        assert not h.contains(222,31) and not h.contains(333,30)
        assert not h.pending_count() and not h.active_claims()
        events = h._connection.execute("""SELECT source_kind,source_id,peer_id,message_id,saved_bytes
            FROM download_completion_events ORDER BY message_id""").fetchall()
        assert [(kind, source, physical, mid) for kind, source, physical, mid, _ in events] == [
            ("link_comment", 222, 333, 29), ("link_comment", 222, 333, 31)]
        assert [size for *_, size in events] == [4, 4]
    assert set(p.name for p in (args["settings"].download_dir/"source/评论/333/videos").iterdir()
               if p.suffix==".mp4") == {"20260102_29.mp4","20260102_31.mp4"}
    assert "保存 0 个，跳过 5 条" in asyncio.run(ld.save_link(c,POST,**args))
    assert len(c.taken)==2


@pytest.mark.parametrize("scope,link_request,root",[
    ("album", LinkRequest.parse("t.me/source/8?comment=29"), 8),
    ("album", LinkRequest.parse("t.me/c/333/29", "t.me/source/8"), 8),
    ("thread", POST, 8),
], ids=["comment_album","paired_album","post_with_comments"])
def test_sibling_refresh_uses_exact_reply_and_pinned_source(monkeypatch,tmp_path,scope,link_request,root):
    db, _, args = setup_transfer(monkeypatch,tmp_path)
    args["scope"]=scope
    c=Client()
    async def rows(*a, **kw):
        yield c.item(30)
    monkeypatch.setattr(ld,"iter_"+scope,rows)
    calls=[]
    async def resolve(client, ref):
        calls.append(ref)
        assert (ref.target.peer,ref.target.mid,ref.target.comment,ref.original)==(222,root,30,None)
        return c.item(30)
    monkeypatch.setattr(ld,"resolve_link",resolve)
    old = c.download_media
    async def expire(target, **kw):
        if not calls:
            raise FileReferenceExpiredError(None)
        return await old(target,**kw)
    c.download_media=expire
    assert "保存 1 个" in asyncio.run(ld.save_link(c,link_request,**args))
    assert len(calls)==1 and isinstance(c.taken[0],MessageMediaDocument)


@pytest.mark.parametrize("fate",["cancel","stopping","forbidden","full_disk","wait","broken_page","one_failure"])
def test_batch_interrupts_stop_enumeration_or_continue_local_failure(monkeypatch,tmp_path,fate):
    db, logs, args=setup_transfer(monkeypatch,tmp_path)
    c=Client()
    state={"stopping":False}
    yielded=[]
    closed=[]
    async def rows(client,request,**kw):
        try:
            for mid in (35,34,33):
                yielded.append(mid)
                if mid==34 and fate=="broken_page":
                    raise TGDLInputError("分页异常")
                yield c.item(mid)
        finally:
            closed.append(True)
    monkeypatch.setattr(ld,"iter_thread",rows)
    old=c.download_media
    async def transfer(target, **kw):
        if yielded==[35]:
            if fate=="cancel":
                raise asyncio.CancelledError()
            if fate=="stopping":
                state["stopping"]=True
            if fate=="forbidden":
                raise ChannelPrivateError(None)
            if fate=="full_disk":
                raise OSError(errno.ENOSPC,"disk full")
            if fate=="wait":
                raise FloodWaitError(None,capture=130)
            if fate=="one_failure":
                raise RuntimeError("one file issue")
        return await old(target,**kw)
    c.download_media=transfer
    args["stopping"]=lambda:state["stopping"]
    if fate=="one_failure":
        result=asyncio.run(ld.save_link(c,POST,**args))
        assert "已查看 3 条，保存 2 个，跳过 0 条，失败 1 个" in result
        assert any("消息 35" in t for t in logs)
    else:
        exc={"cancel":asyncio.CancelledError,"stopping":asyncio.CancelledError,"full_disk":OSError,
             "forbidden":ChannelPrivateError,"wait":FloodWaitError,"broken_page":TGDLInputError}[fate]
        with pytest.raises(exc):
            asyncio.run(ld.save_link(c,POST,**args))
        assert yielded==([35,34] if fate=="broken_page" else [35])
        assert any("本次未全部处理" in t for t in logs)
    assert closed==[True] and args["slots"].base_in_use("A")==0
    with closing(DownloadHistory(db)) as h:
        assert not h.active_claims() and not h.pending_count()
        assert h.contains(333,35)==(fate in ("stopping","broken_page"))


def test_no_ordinary_slot_does_not_walk_thread(monkeypatch,tmp_path):
    _,logs,args=setup_transfer(monkeypatch,tmp_path)
    args["slots"].configure(make_plan([("A",1,[{"mode":"realtime","peer_id":22}])]))
    c=Client()
    async def rows(client,request,**kw):
        yield c.item(40)
        pytest.fail("do not scan past a global blocked state")
    monkeypatch.setattr(ld,"iter_thread",rows)
    with pytest.raises(TGDLInputError,match="全部预留"):
        asyncio.run(ld.save_link(c,POST,**args))
    assert any("保存 0 个" in t for t in logs) and not c.taken


@pytest.mark.parametrize("bad",[
    LinkRequest.parse("t.me/c/333/29", "t.me/source/8"),
    LinkRequest.parse("t.me/source/8?comment=29"),
])
def test_thread_requires_unambiguous_original_link(tmp_path,monkeypatch,bad):
    _,_,args=setup_transfer(monkeypatch,tmp_path)
    with pytest.raises(TGDLInputError,match="第一栏"):
        asyncio.run(ld.save_link(None,bad,**args))


@pytest.mark.parametrize("scope,comment", [("thread",True),("album",False)])
def test_deleted_item_during_refresh_does_not_lose_next_sibling(monkeypatch,tmp_path,scope,comment):
    from dataclasses import replace
    db,logs,args=setup_transfer(monkeypatch,tmp_path)
    c=Client()
    args["scope"]=scope
    async def rows(*a,**kw):
        for mid in (35,34):
            item=c.item(mid,comment=comment)
            yield replace(item,original_mid=7) if comment else item
    monkeypatch.setattr(ld,"iter_"+scope,rows)
    async def resolve(client,request):
        assert request.target.peer==222
        assert (request.target.mid,request.target.comment)==((7,35) if comment else (35,None))
        raise ld.LinkedItemUnavailable("该消息已删除")
    monkeypatch.setattr(ld,"resolve_link",resolve)
    old=c.download_media
    async def expired(target,**kw):
        if target.document.id==35:
            raise FileReferenceExpiredError(None)
        return await old(target,**kw)
    c.download_media=expired
    assert "已查看 2 条，保存 1 个，跳过 0 条，失败 1 个" in asyncio.run(ld.save_link(c,POST,**args))
    assert any("消息 35" in t for t in logs)
    with closing(DownloadHistory(db)) as h:
        assert h.contains(333 if comment else 222,34)
        assert not h.active_claims()


@pytest.mark.parametrize("scope",["single","album","thread"])
def test_ui_pins_scope_at_click_and_ignores_disabled_origin(monkeypatch,scope):
    from tgdl import link_gui
    from tests.test_link_gui import app_for, Choice
    import threading
    app=app_for(monkeypatch,initial="default")
    done=threading.Event()
    app._link_controls=lambda: done.set() if not app._link_jobs else None
    app._link_scope=Choice(scope)
    app._link_url=Choice("https://t.me/source/8?single" if scope=="thread" else "t.me/c/333/29")
    app._link_origin=Choice("t.me/source/8")
    observed=[]
    async def transfer(client, request, *, scope, **kw):
        observed.append((scope,request))
        kw["on_start"]()
        assert app._link_jobs["default"].started
        kw["on_idle"]()
        assert not app._link_jobs["default"].started
        return "测试已完成"
    monkeypatch.setattr(link_gui,"save_link",transfer)
    try:
        app._start_link_download()
        assert done.wait(3)
        assert len(observed)==1 and observed[0][0]==scope
        assert (observed[0][1].original is None)==(scope=="thread")
    finally:
        app.loop.stop();app.loop._thread.join(2)


def test_ui_defaults_to_single_on_new_tab():
    from tgdl.link_gui import LinkDownloadUI

    class Widget:
        def __init__(self,*args,**opts): self.opts=opts
        def grid(self,**kw): return self
        def pack(self,**kw): return self
        def configure(self,**kw): self.opts.update(kw)
        def columnconfigure(self,*a,**kw): pass
    class Var:
        def __init__(self,value=None): self.value=value
        def get(self): return self.value
        def set(self,v): self.value=v
    t=NS(**{k:Widget for k in ("Label","Frame","Entry","Button","Checkbutton","Radiobutton")})
    ui=LinkDownloadUI()
    ui.tk=NS(StringVar=Var)
    ui.ttk=t
    ui.type_photo=ui.type_video=ui.type_anim=Var()
    ui._build_link_tab(None)
    assert ui._link_scope.get()=="single"
    for mode in ("thread","album","single"):
        ui._link_scope.set(mode)
        ui._link_scope_changed()
        assert ui._link_origin_entry.opts["state"]==("disabled" if mode=="thread" else "normal")


def test_expired_album_discussion_reply_refresh_end_to_end(monkeypatch,tmp_path):
    """A has the comment button, but the forwarded root belongs to sibling B."""
    from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetHistoryRequest, GetRepliesRequest
    from telethon.tl.types import MessageFwdHeader, MessageReplies, MessageReplyHeader

    class Wire(Client):
        def __init__(self):
            super().__init__()
            self.group=Channel(333,"discussion",None,NOW,megagroup=True)
            self.a,self.b=(self.item(mid,comment=False,text=True).message for mid in (8,9))
            self.a.grouped_id=self.b.grouped_id=77
            self.a.replies=MessageReplies(1,1,comments=True,channel_id=333)
            self.root=Message(20,PeerChannel(333),NOW,"",
                fwd_from=MessageFwdHeader(NOW,from_id=PeerChannel(222),channel_post=9))
            self.reply=self.item(35).message
            self.reply.reply_to=MessageReplyHeader(reply_to_msg_id=20)
            self.expired=False
            self.refreshes=0
        async def get_entity(self,p):
            assert p in ("@source",PeerChannel(222))   # No group history or membership.
            return self.channel
        async def get_messages(self,p,ids):
            assert p is self.channel
            return {8:self.a,9:self.b}[ids]
        async def __call__(self,req):
            if isinstance(req,GetHistoryRequest):
                assert req.peer is self.channel
                return NS(messages=[self.b,self.a] if req.add_offset else [],chats=[self.channel])
            if isinstance(req,GetDiscussionMessageRequest):
                assert req.peer is self.channel and req.msg_id==8
                return NS(messages=[self.root],chats=[self.channel,self.group])
            assert isinstance(req,GetRepliesRequest) and req.peer is self.group and req.msg_id==20
            if req.limit==1:
                self.refreshes+=1
                assert req.min_id==34 and req.max_id==36
                return NS(messages=[self.reply],chats=[self.group])
            return NS(messages=[self.reply] if not req.offset_id else [],chats=[self.group])
        async def download_media(self,target,**kwargs):
            assert isinstance(target, MessageMediaDocument)
            if not self.expired:
                self.expired=True
                raise FileReferenceExpiredError(None)
            return await super().download_media(target,**kwargs)

    db,_,args=setup_transfer(monkeypatch,tmp_path)
    c=Wire()
    result=asyncio.run(ld.save_link(c,POST,**args))
    assert "已查看 3 条，保存 1 个，跳过 2 条，失败 0 个" in result
    assert c.refreshes==1 and len(c.taken)==1
    with closing(DownloadHistory(db)) as h:
        assert h.contains(333,35) and not h.contains(222,35)
    assert (args["settings"].download_dir/"source/评论/333/videos/20260102_35.mp4").read_bytes()==b"1234"


@pytest.mark.parametrize("scope", ["single", "album", "thread"])
def test_preview_video_is_skipped_without_history_and_can_be_requested_later(tmp_path, monkeypatch, scope):
    from threading import Event
    from telethon.tl.types import MessageFwdHeader, MessageMediaWebPage, WebPage
    from tgdl import preview_policy

    monkeypatch.setattr(preview_policy, "_ENABLED", Event())
    preview_policy.save(tmp_path, True)
    db, _, args = setup_transfer(monkeypatch, tmp_path)
    args["scope"] = scope
    c = Client()
    item = c.item(58922)
    item.message.media = MessageMediaWebPage(WebPage(1, "https://example.org", "example.org", 1,
                                                     document=item.message.media.document))
    sibling = c.item(58923)
    sibling.message.fwd_from = MessageFwdHeader(NOW, from_id=PeerChannel(444))
    sibling.message.message = "caption with https://example.org"
    async def resolve(client, request):
        return item
    async def rows(client, request, **kwargs):
        yield item
        yield sibling
    monkeypatch.setattr(ld, "resolve_link", resolve)
    monkeypatch.setattr(ld, "iter_thread", rows)
    monkeypatch.setattr(ld, "iter_album", rows)

    result = asyncio.run(ld.save_link(c, POST, **args))
    assert (preview_policy.SKIP_REASON if scope == "single" else "保存 1 个，跳过 1 条，失败 0 个") in result
    with closing(DownloadHistory(db)) as h:
        assert not h.contains(333, 58922)
        assert h.contains(333, 58923) == (scope != "single")
        assert not h.active_claims()
    preview_policy.save(tmp_path, False)
    args["scope"] = "single"
    asyncio.run(ld.save_link(c, POST, **args))
    with closing(DownloadHistory(db)) as h:
        assert h.contains(333, 58922)
