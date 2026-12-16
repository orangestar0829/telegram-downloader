"""Offline protocol tests; synthetic TL objects, no real account or media I/O."""
import asyncio
from datetime import datetime, timezone
import time
from types import SimpleNamespace

import pytest

from tests.bot_fixtures import DEMO
from telethon import errors, types as tl
from telethon.client import users
from telethon.sessions import MemorySession
from telethon.tl.functions.messages import GetBotCallbackAnswerRequest

from tgdl import miaomiao_bot as engine
from tgdl.client import DiagnosticTelegramClient

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
BOT = 777
HANDLE = "@trial_fixture_bot"
FOLDER = engine.Folder(1, "示例 (A)", 35, 1)


@pytest.fixture(autouse=True)
def fast_poll(monkeypatch):
    monkeypatch.setattr(engine, "_POLL_SECONDS", 0)
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 1.0)


def button(text, data):
    return tl.KeyboardInlineButton(text, tl.InlineButtonTypeCallback(data))


def msg(mid, text="", *buttons, **kw):
    markup = tl.ReplyInlineMarkup([tl.KeyboardInlineButtonRow(list(buttons))]) if buttons else None
    return tl.Message(mid, tl.PeerUser(BOT), NOW, text, reply_markup=markup, **kw)


def welcome():
    return msg(11, "🤖 示例资料库\n💰 账户金币结余：0\n📊 示例摘要\n • 示例总数：44 项",
               button("📜 浏览记录", b"history"), button("🗂️ 资料目录", b"list-A"),
               button("⭐ 已标记", b"favorite"), button("📥 积分说明", b"coins"))


def page(mid=11, index=1, total=1, pages=1, rows=((1, "示例 (A)", 35),)):
    title = f"🗂 资料目录\n\n累计 {total} 项（页 {index}/{pages} ）\n\n"
    lines = [f"{n}. 📁{name} ({count}条)" for n, name, count in rows]
    buttons = [button(str(n), f"choice-{index}-{n}".encode()) for n, _, _ in rows]
    buttons.append(button(f"📍 {index}/{pages} 定位", b"jump"))
    if index < pages:
        buttons.append(button("➡️ 后页", f"page-{index+1}".encode()))
    return msg(mid, title + "\n\n".join(lines), *buttons)


def detail(mid=11, name="示例 (A)", count=35, suffix=""):
    return msg(mid, f"📁 {name}\n📖 资料统计：\n • 资料数：{count} 条\n • 总大小：1 GB"
               f"\n🔗 分享链接：\nhttps://example.invalid/?start=ignored{suffix}",
               button("📋 阅读资料", b"show-data"), button("🗂 资料目录", b"list-B"))


def partial(mid=40, n=26, total=35, *, start=1):
    return msg(mid, f"✅ 分组已送达\n\n已投递：{n} / {total} 件\n继续阅读下一组资料 ↓",
               button("➡️ 读取下一组", b"next-data"), button(f"📍 {start}-{n}/{total} 定位", b"jump"),
               button("📁 资料详情", b"details"), button("🗂 资料目录", b"list-C"))


def terminal(mid=52, total=35, *, start=None):
    if start is None:
        start = 27 if total == 35 else 1
    if total == 13:
        return msg(mid, "✅ 资料投递完毕\n\n共投递 13 件",
                   button("📍 1-13/13 定位", b"jump"), button("📁 资料详情", b"details"),
                   button("☆ 标记", b"favorite"), button("🗃️ 资料目录", b"list-D"))
    return msg(mid, f"✅ 资料投递完毕\n\n共投递 {total} 件",
               button(f"📍 {start}-{total}/{total} 定位", b"jump"), button("📁 资料详情", b"details"),
               button("🗂 资料目录", b"list-D"))


def video(mid, text="", *, group=None, media_id=None, size=10, **kw):
    doc = tl.Document(media_id or mid, 1, b"ref", NOW, "video/mp4", size, 2,
                      [tl.DocumentAttributeFilename(f"sample-{mid}.mp4")])
    return msg(mid, text, media=tl.MessageMediaDocument(document=doc), grouped_id=group, **kw)


def photo(mid, text="", *, group=None):
    payload = tl.Photo(mid, 1, b"ref", NOW, [tl.PhotoSize("x", 24, 24, 100)], 2)
    return msg(mid, text, media=tl.MessageMediaPhoto(photo=payload), grouped_id=group)


class Client:
    """An in-memory chat. Repeat a message ID in the script to edit an existing panel."""

    def __init__(self, *steps):
        self.user = tl.User(BOT, username=HANDLE[1:], bot=True, first_name="示例 测试 bot")
        self.rows = {2: video(2), 3: terminal(3)}
        self.welcome = welcome()
        self.script = list(steps)
        self.actions = []
        self.answer = tl.messages.BotCallbackAnswer(0)
        self.before_read = None

    async def get_entity(self, handle):
        assert handle == HANDLE
        return self.user

    async def send_message(self, bot, text):
        assert bot is self.user and text == "/start"
        self.actions.append(text)
        self.rows[10] = msg(10, text, out=True)
        self.rows[11] = self.welcome
        return self.rows[10]

    async def __call__(self, request):
        assert isinstance(request, GetBotCallbackAnswerRequest)
        assert request.peer is self.user
        self.actions.append((request.msg_id, request.data))
        if isinstance(self.answer, Exception):
            raise self.answer
        for row in self.script.pop(0):
            self.rows[row.id] = row
        return self.answer

    async def get_messages(self, bot, *, min_id=0, ids=None, limit=None):
        assert bot is self.user
        if self.before_read:
            self.before_read(self, ids, limit)
        if ids is not None:
            return self.rows.get(ids)
        return [self.rows[mid] for mid in sorted(self.rows, reverse=True) if mid > min_id][:limit]


class ContentNoticeClient(Client):
    def __init__(self, *steps, answer, action=b"show-data"):
        super().__init__(*steps)
        self.content_answer, self.action = answer, action

    async def __call__(self, request):
        self.answer = (self.content_answer if request.data == self.action
                       else tl.messages.BotCallbackAnswer(0))
        return await super().__call__(request)


def scan(client, *, folder=FOLDER, **kwargs):
    return asyncio.run(engine.scan_folders(client, HANDLE, (folder,), plugin=DEMO, expected_bot_id=BOT, **kwargs))


def single_batch(count, *messages, end_id=52):
    folder = engine.Folder(1, FOLDER.name, count, 1)
    c = Client([page(rows=[(1, folder.name, count)])], [detail(count=count)],
               [*messages, terminal(end_id, count)])
    return c, folder


def catalog(client):
    return asyncio.run(engine.list_folders(client, HANDLE, plugin=DEMO))


def test_catalog_handles_edits_and_new_pages_without_opening_any_of_44_folders():
    pages = []
    for i in range(5):
        first = 10 * i + 1
        rows = [(n, f"示例 {n}", 2) for n in range(first, min(45, first + 10))]
        pages.append([page(11 + i // 2, i + 1, 44, 5, rows)])
    c = Client(*pages)
    result = catalog(c)
    assert result.bot_id == BOT and len(result.folders) == 44
    assert result.folders[-1] == engine.Folder(44, "示例 44", 2, 5)
    assert c.actions == ["/start", (11, b"list-A"), (11, b"page-2"), (11, b"page-3"),
                         (12, b"page-4"), (12, b"page-5")]


def test_local_numbers_restart_on_each_page_with_benign_plain_toast():
    pages = [[page(index=i, total=44, pages=5,
                   rows=[(n, f"目录{i}-{n}", 1) for n in range(1, 11 if i < 5 else 5)])]
             for i in range(1, 6)]
    folder = catalog(Client(*pages)).folders[-1]
    c = Client(*pages, [detail(name=folder.name, count=1)], [photo(12), terminal(total=1)])
    c.answer = tl.messages.BotCallbackAnswer(0, message="正在加载...")
    assert scan(c, folder=folder).completed == (engine.Folder(4, "目录5-4", 1, 5),)
    assert c.actions[-2:] == [(11, b"choice-5-4"), (11, b"show-data")]


def test_single_folder_trial_26_then_35_ignores_ad_albums_and_stops_at_terminal():
    # The reported 26 + 9 includes two sponsor photos in each batch.
    first = [video(mid) for mid in range(12, 36)]
    last = [video(mid) for mid in range(41, 48)]
    c = Client([page()], [detail()],
               [*first, photo(38, group=99), photo(39, "赞助奖励", group=99), partial()],
               [*last, photo(50, "赞助", group=100), photo(51, group=100), terminal()])
    status = []
    result = scan(c, progress=status.append)
    assert result.completed == (FOLDER,) and result.received == 35
    assert result.filtered == 4 and result.filtered_groups == 2
    assert [item.message_id for item in result.items] == [m.id for m in first + last]
    assert result.items[0] == engine.Item(
        FOLDER, 12, None, 10, "video", "sample-12.mp4", 12,
        message_day=first[0].date.strftime("%Y%m%d"), media_suffix=".mp4",
    )
    assert sum(item.size for item in result.items) == 310
    assert status[-2:] == ["Bot 已发送：26/35 条", "Bot 已发送：35/35 条"]
    assert c.actions == ["/start", (11, b"list-A"), (11, b"choice-1-1"), (11, b"show-data"),
                         (40, b"next-data")]


def test_second_page_selection_edited_batch_panels_and_custom_filter():
    chosen = engine.Folder(2, "示例 (A)", 6, 2)
    c = Client([page(total=2, pages=2, rows=[(1, "其他", 5)])],
               [page(11, 2, 2, 2, [(2, chosen.name, 6)])], [detail(count=6)],
               [video(12, group=7), photo(13, "赞助"), partial(11, 2, 6)],
               [video(14, "Promo", group=7), video(15, "promo"), video(16, media_id=12),
                video(17, media_id=12), terminal(11, 6, start=3)])
    result = asyncio.run(engine.scan_folders(c, HANDLE, (chosen,), (" pROMo ",), plugin=DEMO, expected_bot_id=BOT))
    assert [i.message_id for i in result.items] == [13, 16]
    assert result.items[0].size == 100 and result.items[0].kind == "photo"
    assert result.filtered == 3 and result.filtered_groups == 2
    assert c.actions[-3:] == [(11, b"choice-2-2"), (11, b"show-data"), (11, b"next-data")]


def test_unreadable_size_is_unknown_protected_or_ephemeral_media_not_preserved():
    short = video(13)
    short.media.ttl_seconds = 10
    c, folder = single_batch(3, video(12, size=0), short, video(14, noforwards=True),
                             msg(15, "链接预览", media=tl.MessageMediaWebPage(tl.WebPageEmpty(1))))
    result = scan(c, folder=folder)
    assert [i.message_id for i in result.items] == [12] and result.items[0].size is None
    assert result.received == 3 and result.count_only == 2


@pytest.mark.parametrize("bad_handle", ["", "xyz", "https://example.invalid", "@bot?a=secret",
                                        "123456", "@one", "@1234", "@ok_bot\n/start"])
def test_handle_must_be_explicit(bad_handle):
    c = Client()
    with pytest.raises(engine.BotError):
        asyncio.run(engine.list_folders(c, bad_handle, plugin=DEMO))
    assert not c.actions


@pytest.mark.parametrize("changes", [{"username": "other"}, {"bot": False}, {"scam": True},
                                     {"first_name": "other"}, {"id": BOT + 1},
                                     {"send_paid_messages_stars": 1}])
def test_wrong_bot_or_changed_identity_never_receives_a_command(changes):
    c = Client()
    for key, value in changes.items():
        setattr(c.user, key, value)
    with pytest.raises(engine.BotError):
        scan(c)
    assert not c.actions


@pytest.mark.parametrize("selection", [(), (FOLDER, FOLDER)])
def test_rejects_empty_or_multiple_selection_before_any_operation(selection):
    c = Client()
    with pytest.raises(engine.BotError):
        asyncio.run(engine.scan_folders(c, HANDLE, selection, plugin=DEMO, expected_bot_id=BOT))
    assert not c.actions


@pytest.mark.parametrize("invalid", [
    tl.KeyboardInlineButton("阅读资料", tl.InlineButtonTypeUrl("https://example.invalid")),
    tl.KeyboardInlineButton("阅读资料", tl.InlineButtonTypeCallback(b"secret", requires_password=True)),
    button("阅读资料（扣费）", b"buy"), button("其他", b"unknown"), button("阅读资料", b""),
])
def test_never_uses_unknown_external_or_password_buttons(invalid):
    d = detail()
    d.reply_markup.rows[0].buttons[0] = invalid
    c = Client([page()], [d])
    with pytest.raises(engine.BotError, match="按钮"):
        scan(c)
    assert c.actions[-1] == (11, b"choice-1-1")


def test_duplicate_labels_and_intervening_menu_changes_stop_before_click():
    c = Client()
    c.welcome.reply_markup.rows[0].buttons.append(button("资料目录", b"changed"))
    with pytest.raises(engine.BotError, match="不唯一"):
        catalog(c)
    assert c.actions == ["/start"]

    def edit(client, ids, limit):
        if limit == 1:
            replacement = welcome()
            replacement.reply_markup.rows[0].buttons[1].type.data = b"different"
            client.rows[11] = replacement
    c = Client()
    c.before_read = edit
    with pytest.raises(engine.BotError, match="菜单已变化"):
        catalog(c)
    assert c.actions == ["/start"]


@pytest.mark.parametrize("result", [tl.messages.BotCallbackAnswer(0, alert=True, message="请选择是否继续"),
                                    tl.messages.BotCallbackAnswer(0, has_url=True),
                                    tl.messages.BotCallbackAnswer(0, alert=True, message="请支付银币"),
                                    tl.messages.BotCallbackAnswer(0, url="https://example.invalid"),
                                    tl.messages.BotCallbackAnswer(0, message="请先验证"),
                                    RuntimeError("private details"), asyncio.TimeoutError()])
def test_uncertain_callback_result_never_reclicked_and_errors_are_redacted(result):
    c = Client([page()])
    c.answer = result
    with pytest.raises(engine.BotError) as error:
        catalog(c)
    assert "private" not in str(error.value)
    assert c.actions == ["/start", (11, b"list-A")]


def test_telethon_timeout_never_resubmits_trial_callback_but_other_calls_still_retry(monkeypatch):
    class Sender:
        def __init__(self):
            self.requests = []

        def send(self, request, ordered=False):
            self.requests.append(request)
            result = asyncio.get_running_loop().create_future()
            if len(self.requests) == 1:
                result.set_exception(errors.TimedOutError(request, "OFFLINE_TEST_TIMEOUT"))
            else:
                result.set_result(tl.messages.BotCallbackAnswer(0))
            return result

    async def no_delay(_seconds):
        pass

    monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=no_delay))

    async def run():
        chat = Client()
        chat.user.access_hash = 111
        chat.rows[11] = chat.welcome
        client = DiagnosticTelegramClient(MemorySession(), 1, "offline")
        client.get_messages = chat.get_messages
        client._sender = sender = Sender()
        retries = client._request_retries
        trial = engine._Trial(client, chat.user, None, None, plugin=DEMO)
        trial.high = 11
        with pytest.raises(engine.BotError, match="未重复点击"):
            await trial.click(chat.welcome, "资料目录", expected_titles=("资料目录",))
        assert len(sender.requests) == 1 and sender.requests[0].data == b"list-A"
        assert client._sender is sender and client._request_retries == retries
        other = Sender()
        await client._call(other, GetBotCallbackAnswerRequest(chat.user, 17, data=b"other"))
        assert len(other.requests) == 2

    asyncio.run(run())


@pytest.mark.parametrize("cached", [False, True])
def test_flood_waits_survive_and_cancellation_during_cached_wait_stops_send(monkeypatch, cached):
    waits, submissions = [], []

    async def record_delay(seconds):
        waits.append(seconds)

    def send(request, ordered=False):
        submissions.append(request)
        future = asyncio.get_running_loop().create_future()
        future.set_exception(errors.FloodWaitError(request, capture=10))
        return future

    monkeypatch.setattr(users, "asyncio", SimpleNamespace(sleep=record_delay))

    async def run():
        chat = Client()
        chat.user.access_hash = 111
        chat.rows[11] = chat.welcome
        client = DiagnosticTelegramClient(MemorySession(), 1, "offline")
        client.get_messages = chat.get_messages
        client._sender = SimpleNamespace(send=send)
        key = GetBotCallbackAnswerRequest.CONSTRUCTOR_ID
        if cached:
            client._flood_waited_requests[key] = time.time() + 10
        trial = engine._Trial(client, chat.user, None, lambda: cached and bool(waits), plugin=DEMO)
        trial.high = 11
        with pytest.raises(engine.BotError, match="已停止 Bot 试跑" if cached else "未重复点击"):
            await trial.click(chat.welcome, "资料目录", expected_titles=("资料目录",))
        assert len(waits) == 1 and 3 < waits[0] <= 10
        assert len(submissions) == (0 if cached else 1)
        if not cached:
            assert client._flood_waited_requests[key] > time.time()

    asyncio.run(run())


@pytest.mark.parametrize("answer", [
    tl.messages.BotCallbackAnswer(0, alert=True),
    tl.messages.BotCallbackAnswer(0, native_ui=True),
    tl.messages.BotCallbackAnswer(0, native_ui=True, alert=True, message="正在加载…"),
])
def test_catalog_reads_fresh_pages_after_harmless_callback_display_flags(answer):
    c = Client([page(total=2, pages=2)],
               [page(12, 2, 2, 2, [(2, "另一个目录", 2)])])
    c.answer = answer
    out = catalog(c)
    assert [f.page for f in out.folders] == [1, 2]
    assert c.actions == ["/start", (11, b"list-A"), (11, b"page-2")]


def test_catalog_status_does_not_substitute_for_fresh_valid_folder_list():
    c = Client([msg(12, "其他菜单", button("后页", b"ignored"))])
    c.answer = tl.messages.BotCallbackAnswer(0, alert=True)
    with pytest.raises(engine.BotError, match="非预期菜单|无法识别文件夹列表"):
        catalog(c)
    assert c.actions == ["/start", (11, b"list-A")]


@pytest.mark.parametrize("flags", [{}, {"alert": True}, {"native_ui": True}])
def test_opening_folder_stops_on_unknown_notice_regardless_of_presentation(flags):
    class FolderAlertClient(Client):
        async def __call__(self, request):
            self.answer = (tl.messages.BotCallbackAnswer(0)
                           if request.data == b"list-A"
                           else tl.messages.BotCallbackAnswer(0, message="请人工处理", **flags))
            return await super().__call__(request)

    c = FolderAlertClient([page()], [detail()])
    with pytest.raises(engine.BotError, match="打开文件夹.*需要核对") as error:
        scan(c)
    assert "请人工处理" not in str(error.value)
    assert c.actions == ["/start", (11, b"list-A"), (11, b"choice-1-1")]


@pytest.mark.parametrize("two_batches", [False, True])
def test_status_flags_are_supported_when_each_trial_panel_is_valid(two_batches):
    count = 35 if two_batches else 13
    chosen = engine.Folder(2, "目录试跑", count, 1)
    steps = [[page(rows=[(2, chosen.name, count)])], [detail(name=chosen.name, count=count)]]
    if two_batches:
        steps.extend([
            [*[video(i) for i in range(12, 38)], partial()],
            [*[photo(i) for i in range(41, 50)], terminal()],
        ])
    else:
        steps.append([*[photo(i) for i in range(12, 21)], *[video(i) for i in range(21, 25)],
                      terminal(25, count)])
    c = Client(*steps)
    c.answer = tl.messages.BotCallbackAnswer(0, native_ui=True, alert=True)
    result = asyncio.run(engine.scan_folders(c, HANDLE, (chosen,), plugin=DEMO, expected_bot_id=BOT))
    assert result.completed == (chosen,) and result.received == count
    assert len(result.items) == count
    expected = [b"list-A", b"choice-1-2", b"show-data"] + ([b"next-data"] if two_batches else [])
    assert [action[1] for action in c.actions[1:]] == expected


def page_two_trial(answer, *content):
    # Page-local #2 is the twelfth catalog entry. No real callback payloads.
    folder = engine.Folder(2, "第十二个目录", 13, 2)
    steps = [[page(index=i, total=44, pages=5, rows=[
        (n, folder.name if (i, n) == (2, 2) else f"目录{i}-{n}", 13)
        for n in range(1, 11)
    ])] for i in (1, 2)]
    return (ContentNoticeClient(*steps, [detail(name=folder.name, count=13)],
                                list(content), answer=answer), folder)


def thirteen_items():
    return ([photo(i, group=10) for i in range(12, 21)]
            + [video(i, group=11) for i in range(21, 25)])


def test_linked_sponsor_before_13_message_terminal_is_neither_action_nor_attachment():
    sponsor = msg(25, "👉【赞助领取示例】👈",
                  entities=[tl.MessageEntityTextUrl(2, 12, "https://example.invalid/sponsor")],
                  media=tl.MessageMediaWebPage(tl.WebPageEmpty(1)))
    answer = tl.messages.BotCallbackAnswer(0, message="内容正在投递")
    c, folder = page_two_trial(answer, *thirteen_items(), sponsor, terminal(26, 13))
    manifest = scan(c, folder=folder)
    assert manifest.received == 13 and len(manifest.items) == 13
    assert [i.kind for i in manifest.items] == ["photo"] * 9 + ["video"] * 4
    assert manifest.filtered_groups == 1 and manifest.filtered == 0
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 5


def sponsor_caption(body):
    return ("【示例】赞助通知\n【了解更多】\n" + body
            + "\n👉【赞助领取示例】👈")


@pytest.mark.parametrize("body", [
    "摄影专题预览：解锁更多回顾。另有银币活动。",
    "插画预览：解锁多张海报。\n无需付费。",
    "星空主题预告，点击以下链接加入群组解锁专题图库！",
])
@pytest.mark.parametrize("media", [photo, video])
def test_passive_sponsor_uses_verified_batch_not_weak_caption_words(body, media):
    ad = media(37, sponsor_caption(body))
    first = [video(i) for i in range(12, 37)]
    last = [video(i) for i in range(41, 50)]
    c = Client([page()], [detail()], [*first, ad, partial()], [*last, terminal()])
    result = scan(c, keywords=("无关词",))
    assert result.completed == (FOLDER,) and result.received == 35
    assert result.filtered == result.filtered_groups == 1
    assert [item.message_id for item in result.items] == [m.id for m in first + last]
    assert c.actions == ["/start", (11, b"list-A"), (11, b"choice-1-1"), (11, b"show-data"),
                         (40, b"next-data")]


@pytest.mark.parametrize("panel, count, error", [
    (None, 26, "等待 Bot 回复超时"),
    ("partial", 25, "报告发送 26 条，核实到 25 条媒体"),
    ("range", 26, "跳转范围与本批发送进度不一致"),
])
def test_passive_sponsor_cannot_make_up_for_missing_batch_evidence(panel, count, error, monkeypatch):
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 0.05)
    ad = photo(37, sponsor_caption("摄影专题预览：解锁更多回顾。"))
    rows = [*[video(i) for i in range(12, 11 + count)], ad]
    if panel:
        rows += [partial(start=2 if panel == "range" else 1)]
    c = Client([page()], [detail()], rows)
    with pytest.raises(engine.BotError, match=error):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


@pytest.mark.parametrize("condition, diagnosis", [
    ("支付 5 银币解锁", "支付"), ("先加群才能继续", "人工操作"),
    ("请验证身份", "验证"), ("请授权后继续", "授权"),
    ("解锁：5", "人工操作"), ("请先解锁才能领取", "人工操作"),
    ("Purchase access to proceed", "人工操作"), ("本批内容需扫码", "人工操作"),
    ("不是不需要付费", "付费"),
    ("须点击下方链接进群解锁本目录", "人工操作"),
    ("点击下方链接进群解锁完整版内容以继续当前目录", "人工操作"),
    ("点击下方链接进群解锁本文件夹", "人工操作"),
    ("点击以下链接加入群组解锁专题后，才可获取余下文件", "人工操作"),
])
def test_explicit_sponsor_gate_stops_even_with_complete_batch(condition, diagnosis):
    ad = photo(37, sponsor_caption("展览预告，解锁更多花絮。\n" + condition))
    c = Client([page()], [detail()], [*[video(i) for i in range(12, 37)], ad, partial()])
    with pytest.raises(engine.BotError, match="已停止") as stop:
        scan(c, keywords=("赞助", "解锁", "加群", "验证", "授权"))
    assert diagnosis in (stop.value.word, stop.value.category)
    assert stop.value.message_id == 37 and condition not in str(stop.value)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


@pytest.mark.parametrize("guard", [
    "plain-text", "ordinary-caption", "url-button", "callback", "invoice", "paid-media",
    "paid-message-stars", "paid-suggested-stars", "paid-suggested-ton", "forwarded", "verification-toast",
])
def test_sponsor_weak_word_exception_requires_ordinary_media_and_no_interaction(guard):
    text = sponsor_caption("活动预告：解锁更多花絮。")
    ad = photo(37, text)
    if guard == "plain-text":
        ad = msg(37, text)
    elif guard == "ordinary-caption":
        ad = photo(37, "推广报告：解锁更多花絮。")
    elif guard == "url-button":
        ad.reply_markup = msg(99, "", tl.KeyboardInlineButton(
            "请先加群再继续", tl.InlineButtonTypeUrl("https://example.invalid/"))).reply_markup
    elif guard == "callback":
        ad.reply_markup = msg(99, "", button("活动入口", b"do-not-click")).reply_markup
    elif guard == "invoice":
        ad.media = tl.MessageMediaInvoice("示例账单", "测试", "XTR", 5, "")
    elif guard == "paid-media":
        ad.media = tl.MessageMediaPaidMedia(stars_amount=5, extended_media=[])
    elif guard == "paid-message-stars":
        ad.paid_message_stars = 5
    elif guard == "paid-suggested-stars":
        ad.paid_suggested_post_stars = True
    elif guard == "paid-suggested-ton":
        ad.paid_suggested_post_ton = True
    elif guard == "forwarded":
        ad.fwd_from = tl.MessageFwdHeader(NOW)
    steps = ([page()], [detail()], [*[video(i) for i in range(12, 37)], ad, partial()])
    c = (ContentNoticeClient(*steps, answer=tl.messages.BotCallbackAnswer(0, message="请验证"))
         if guard == "verification-toast" else Client(*steps))
    with pytest.raises(engine.BotError, match="已停止"):
        scan(c, keywords=("赞助", "推广", "解锁"))
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


def test_late_sponsor_caption_filters_whole_album_but_preserves_reported_media_count():
    first = [video(i) for i in range(12, 37)]
    head = photo(37, group=200)
    tail = photo(41, sponsor_caption("摄影专题预告：解锁更多花絮。"), group=200)
    last = [video(i) for i in range(42, 50)]
    c = Client([page()], [detail()], [*first, head, partial()], [tail, *last, terminal()])
    result = scan(c, keywords=("无关词",))
    assert result.completed == (FOLDER,) and result.received == 35
    assert result.filtered == 2 and result.filtered_groups == 1
    assert [item.message_id for item in result.items] == [m.id for m in first + last]


@pytest.mark.parametrize("notice", ["", "正在推送本组内容"])
def test_sponsor_media_counts_toward_13_before_filtering_and_deduplication(notice):
    content = [*thirteen_items()[:11], video(23, media_id=21), photo(24, "赞助")]
    c, folder = page_two_trial(tl.messages.BotCallbackAnswer(0, message=notice),
                               *content, msg(25, "赞助"), terminal(26, 13))
    manifest = scan(c, folder=folder)
    assert manifest.received == 13 and manifest.filtered == 1
    assert len(manifest.items) == 11  # 12 non-ad messages, one repeated file.
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 5


@pytest.mark.parametrize("notice", ["", "正在推送本组内容"])
@pytest.mark.parametrize("other", [msg(24, "正在发送…"), msg(24, "请先授权！"),
                                    msg(24, "普通文字")])
def test_nonmedia_and_sponsor_link_never_fill_in_for_a_missing_media_message(notice, other):
    sponsor = msg(25, "👉【赞助领取示例】👈",
                  entities=[tl.MessageEntityTextUrl(2, 12, "https://example.invalid/sponsor")])
    c, folder = page_two_trial(tl.messages.BotCallbackAnswer(0, message=notice),
                               *thirteen_items()[:12], other, sponsor, terminal(26, 13))
    with pytest.raises(engine.BotError, match="核实到 12 条媒体|人工操作"):
        scan(c, folder=folder)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 5


@pytest.mark.parametrize("n, ad_count", [(24, 1), (25, 2)])
def test_both_short_and_excess_media_including_sponsor_block_next(n, ad_count):
    photos = [photo(37, "赞助", group=90), photo(38, group=90)][:ad_count]
    c = Client([page()], [detail()], [*[video(i) for i in range(12, 12 + n)], *photos,
                                      msg(39, "正在发送…"), partial()])
    with pytest.raises(engine.BotError, match=f"自报不一致.*核实到 {n + ad_count} 条媒体"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


@pytest.mark.parametrize("text, group", [
    ("请先验证身份，才能继续", 7), ("支付 5 银币", None), ("需付 5 元", 9),
    ("请输入口令", None), ("请完成安全检查", 10), ("赞助：请先授权！", None),
    ("请先验证，才能继续（赞助）", 12),
])
def test_interactive_caption_on_media_or_album_is_not_content_even_if_marked_as_ad(text, group):
    c = Client([page()], [detail()], [photo(12, text, group=group), photo(13, group=group),
                                      *[video(i) for i in range(14, 38)], partial()])
    with pytest.raises(engine.BotError, match="人工操作"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


def test_ad_keyword_does_not_hide_a_callback_or_authorization_request():
    for extra in [msg(38, "赞助", button("确认", b"unexpected")), msg(38, "请先授权！")]:
        c = Client([page()], [detail()], [*[video(i) for i in range(12, 38)], extra, partial()])
        with pytest.raises(engine.BotError, match="交互按钮|人工操作"):
            scan(c)
        assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


@pytest.mark.parametrize("span", ["1-12/13", "2-13/13", "1-13/14"])
def test_terminal_jump_range_must_agree_with_progress_when_visible(span):
    end = terminal(25, 13)
    end.reply_markup.rows[0].buttons[0] = button(f"📍 {span} 定位", b"jump")
    c, folder = page_two_trial(tl.messages.BotCallbackAnswer(0), *thirteen_items(), end)
    with pytest.raises(engine.BotError, match="跳转范围"):
        scan(c, folder=folder)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 5


def test_partial_jump_range_mismatch_stops_before_next():
    panel = partial()
    panel.reply_markup.rows[0].buttons[1] = button("📍 1-25/35 定位", b"jump")
    c = Client([page()], [detail()], [*[video(i) for i in range(12, 38)], panel])
    with pytest.raises(engine.BotError, match="跳转范围"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


def test_descriptive_album_captions_are_not_a_request_for_action():
    c, folder = single_batch(3, video(12, "支付系统原理", group=8), photo(13, "密码学基础", group=8),
                             photo(14, "数字签名验证教程"))
    assert len(scan(c, folder=folder).items) == 3


@pytest.mark.parametrize("answer, end_id", [
    (tl.messages.BotCallbackAnswer(0, message="📨 正在为您推送第 1 至 13 条…"), 27),
    (tl.messages.BotCallbackAnswer(0, alert=True, message="本组内容已送达"), 11),
    (tl.messages.BotCallbackAnswer(0, native_ui=True, message="正在处理本组内容，请稍候"), 27),
])
def test_unfamiliar_view_notice_can_finish_from_fresh_terminal_and_13_items(answer, end_id):
    c, folder = page_two_trial(answer, *thirteen_items()[:11], photo(25, group=12),
                               photo(26, "赞助", group=12), terminal(end_id, 13))
    status = []
    manifest = scan(c, folder=folder, progress=status.append)
    assert manifest.received == 13 and manifest.completed == (folder,)
    assert [i.kind for i in manifest.items] == ["photo"] * 9 + ["video"] * 2
    assert manifest.filtered == 2 and manifest.filtered_groups == 1
    assert any("核对本批" in line for line in status)
    assert all(answer.message not in line for line in status)
    assert c.actions == ["/start", (11, b"list-A"), (11, b"page-2"), (11, b"choice-2-2"),
                         (11, b"show-data")]


@pytest.mark.parametrize("answer", [
    tl.messages.BotCallbackAnswer(0, message="请人工处理，是否继续？"),
    tl.messages.BotCallbackAnswer(0, message="请支付银币"),
    tl.messages.BotCallbackAnswer(0, message="请输入口令"),
    tl.messages.BotCallbackAnswer(0, message="请完成安全检查"),
    tl.messages.BotCallbackAnswer(0, message="需付 5 元"),
    tl.messages.BotCallbackAnswer(0, native_ui=True, message="请先验证"),
    tl.messages.BotCallbackAnswer(0, alert=True, message="领取失败，请重试"),
    tl.messages.BotCallbackAnswer(0, message="https://example.invalid/private"),
    tl.messages.BotCallbackAnswer(0, message="服务异常"),
    tl.messages.BotCallbackAnswer(0, has_url=True),
    tl.messages.BotCallbackAnswer(0, url="https://example.invalid/private"),
])
def test_actionable_view_notice_is_not_overridden_even_by_apparent_success(answer):
    c, folder = page_two_trial(answer, *thirteen_items(), terminal(25, 13))
    with pytest.raises(engine.BotError, match="需要核对|付费|链接") as error:
        scan(c, folder=folder)
    assert "private" not in str(error.value)
    assert len(c.actions) == 5 and c.actions[-1] == (11, b"show-data")


@pytest.mark.parametrize("content", [
    [*thirteen_items(), terminal(25, 14)],
    [*thirteen_items(), msg(25, "✅ 资料投递完毕\n共投递 13 件\n请人工确认")],
    [*thirteen_items(), msg(25, "其他菜单", button("下一组", b"never"))],
    [*thirteen_items(), terminal(25, 13), video(26)],
    [*thirteen_items()[:-1], msg(24, "赞助"), terminal(25, 13)],
    [*[msg(i, "普通文字") for i in range(12, 25)], terminal(25, 13)],
    [*thirteen_items()[:-1], video(24, out=True), terminal(25, 13)],
    [*thirteen_items()[:-1], video(24, from_id=tl.PeerUser(BOT + 1)), terminal(25, 13)],
])
def test_unfamiliar_notice_cannot_substitute_for_trustworthy_current_content(content):
    c, folder = page_two_trial(tl.messages.BotCallbackAnswer(0, message="推送中"), *content)
    with pytest.raises(engine.BotError):
        scan(c, folder=folder)
    assert len(c.actions) == 5 and c.actions[-1] == (11, b"show-data")


def test_unfamiliar_notice_cannot_reuse_old_completion_or_authorize_another_click(monkeypatch):
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 0.05)
    answer = tl.messages.BotCallbackAnswer(0, message="推送中")
    c, folder = page_two_trial(answer, *thirteen_items())
    c.rows[3] = terminal(3, 13)
    with pytest.raises(engine.BotError, match="超时"):
        scan(c, folder=folder)
    assert c.actions.count((11, b"show-data")) == 1

    first = [*[video(i) for i in range(12, 38)], partial()]
    c = ContentNoticeClient([page()], [detail()], first, answer=answer)
    with pytest.raises(engine.BotError, match="未点击下一组"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data")


def test_unfamiliar_notice_on_last_batch_can_only_confirm_new_content():
    c = ContentNoticeClient([page()], [detail()], [*[video(i) for i in range(12, 38)], partial()],
                            [*[photo(i) for i in range(41, 50)], terminal()],
                            answer=tl.messages.BotCallbackAnswer(0, message="最后一批已送达"),
                            action=b"next-data")
    assert len(scan(c).items) == 35
    assert c.actions.count((40, b"next-data")) == 1


@pytest.mark.parametrize("answer", [
    tl.messages.BotCallbackAnswer(0, alert=True, message="请支付银币"),
    tl.messages.BotCallbackAnswer(0, native_ui=True, has_url=True),
    tl.messages.BotCallbackAnswer(0, native_ui=True, url="https://example.invalid"),
])
def test_dangerous_callback_stops_even_with_valid_details(answer):
    class FolderAlertClient(Client):
        async def __call__(self, request):
            self.answer = tl.messages.BotCallbackAnswer(0) if request.data == b"list-A" else answer
            return await super().__call__(request)

    c = FolderAlertClient([page()], [detail()])
    with pytest.raises(engine.BotError):
        scan(c)
    assert c.actions == ["/start", (11, b"list-A"), (11, b"choice-1-1")]


def test_wrong_menu_or_manual_private_chat_action_is_not_accepted():
    outgoing, foreign = welcome(), welcome()
    outgoing.out = True
    foreign.peer_id = tl.PeerUser(BOT + 1)
    for bad in [msg(11, "unknown", button("资料目录", b"list")), outgoing, foreign]:
        c = Client()
        c.welcome = bad
        with pytest.raises(engine.BotError):
            catalog(c)
        assert c.actions == ["/start"]


@pytest.mark.parametrize("detail_page", [detail(count=36), detail(name="其他"), detail(suffix="请支付银币")])
def test_mismatched_or_paid_detail_does_not_request_contents(detail_page):
    c = Client([page()], [detail_page])
    with pytest.raises(engine.BotError):
        scan(c)
    assert c.actions[-1] == (11, b"choice-1-1")


def test_catalog_rejects_nonadvancing_page_and_refuses_changed_selection():
    repeated = page(total=2, pages=2)
    c = Client([repeated], [page(12, total=2, pages=2)])
    with pytest.raises(engine.BotError, match="分页"):
        catalog(c)
    assert c.actions[-1] == (11, b"page-2")
    c = Client([page(rows=[(1, "名称已变", 35)])])
    with pytest.raises(engine.BotError, match="所选目录已变化"):
        scan(c)
    assert c.actions[-1] == (11, b"list-A")


@pytest.mark.parametrize("panel", [partial(50, 26), partial(50, 25), partial(50, 27, 50),
                                   partial(50, 35), terminal(50, 34), msg(50, "✅ 资料投递完毕")])
def test_nonadvancing_or_conflicting_batch_progress_stops_without_a_second_next(panel):
    c = Client([page()], [detail()], [*[video(i) for i in range(12, 38)], partial()],
               [video(41), panel])
    with pytest.raises(engine.BotError):
        scan(c)
    assert c.actions.count((40, b"next-data")) == 1
    assert len(c.actions) == 5


def test_sponsor_alone_is_not_completion(monkeypatch):
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 0.05)
    c = Client([page()], [detail()], [photo(12, "赞助")])
    with pytest.raises(engine.BotError, match="等待 Bot 回复超时"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


@pytest.mark.parametrize("panel", [partial(), terminal(start=1)])
def test_short_window_neither_advances_nor_returns_a_complete_manifest(panel):
    c = Client([page()], [detail()], [photo(12, "赞助"), panel])
    with pytest.raises(engine.BotError, match="核实到 1 条媒体"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


def test_extra_first_batch_text_cannot_hide_a_missing_last_batch_message():
    c = Client([page()], [detail()], [*[video(i) for i in range(12, 38)], msg(38, "赞助"), partial()],
               [*[video(i) for i in range(41, 49)], terminal()])
    with pytest.raises(engine.BotError, match="报告发送 9 条，核实到 8 条"):
        scan(c)
    assert c.actions.count((40, b"next-data")) == 1


@pytest.mark.parametrize("interactive", [True, False])
def test_standalone_challenge_caption_or_interactive_attachment_blocks_next_batch(interactive):
    challenge = photo(12, "请先验证，再点击下一组" if not interactive else "请选择")
    if interactive:
        challenge.reply_markup = msg(99, "", button("继续", b"unexpected")).reply_markup
    c = Client([page()], [detail()], [challenge, *[video(i) for i in range(13, 38)], partial()])
    with pytest.raises(engine.BotError, match="验证|交互附件"):
        scan(c)
    assert c.actions[-1] == (11, b"show-data") and len(c.actions) == 4


def test_sponsor_image_link_and_ordinary_caption_are_not_a_challenge():
    ad = photo(13, "赞助：点击购买")
    ad.reply_markup = msg(99, "", tl.KeyboardInlineButton(
        "详情", tl.InlineButtonTypeUrl("https://example.invalid"))).reply_markup
    c, folder = single_batch(2, video(12, "支付系统原理"), ad)
    result = scan(c, folder=folder)
    assert [item.message_id for item in result.items] == [12]
    assert result.filtered == result.filtered_groups == 1
    assert len(c.actions) == 4


def test_cancel_before_a_click():
    c = Client([page()], [detail()], [video(12), partial()])
    with pytest.raises(engine.BotError, match="已停止"):
        scan(c, cancelled=lambda: len(c.actions) >= 4)
    assert c.actions[-1] == (11, b"show-data")


def test_text_sponsor_button_not_opened_or_mistaken_for_control():
    ad = msg(13, "赞助", tl.KeyboardInlineButton("了解", tl.InlineButtonTypeUrl("https://example.invalid")))
    c, folder = single_batch(1, video(12), ad)
    result = scan(c, folder=folder)
    assert result.filtered_groups == 1 and result.filtered == 0
    assert [i.message_id for i in result.items] == [12]
    assert len(c.actions) == 4


def test_edited_terminal_rechecks_late_album_member_before_counting():
    c, folder = single_batch(2, photo(12, group=1), end_id=11)
    def late_caption(client, ids, limit):
        if ids == 11 and len(client.actions) == 4:
            client.rows[13] = photo(13, "赞助", group=1)
    c.before_read = late_caption
    result = scan(c, folder=folder)
    assert not result.items and result.filtered == 2


def test_contradictory_terminal_does_not_advance_or_report_completion():
    end = terminal()
    end.reply_markup.rows[0].buttons.append(button("读取下一组", b"unknown"))
    c = Client([page()], [detail()], [video(12), end])
    with pytest.raises(engine.BotError, match="下一组"):
        scan(c)
    assert len(c.actions) == 4
