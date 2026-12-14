"""Offline protocol tests; only synthetic Telegram TL objects, no session or media I/O."""
import asyncio
from datetime import datetime, timezone

import pytest
from telethon import types as tl
from telethon.tl.functions.messages import GetBotCallbackAnswerRequest

from tgdl import miaomiao_bot as engine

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
    return msg(11, "🤖 欢迎使用网盘机器人\n💰 您的银币余额：0\n📊 资源统计\n • 文件夹：44 个",
               button("📜 历史访问", b"history"), button("🗂️ 文件夹列表", b"list-A"),
               button("⭐ 收藏列表", b"favorite"), button("📥 获取银币", b"coins"))


def page(mid=11, index=1, total=1, pages=1, rows=((1, "示例 (A)", 35),)):
    title = f"🗂 文件夹列表\n\n共 {total} 个文件夹（第 {index}/{pages} 页）\n\n"
    lines = [f"{n}. 📁{name} ({count}条)" for n, name, count in rows]
    buttons = [button(str(n), f"choice-{index}-{n}".encode()) for n, _, _ in rows]
    buttons.append(button(f"📍 {index}/{pages} 跳转", b"jump"))
    if index < pages:
        buttons.append(button("➡️ 下一页", f"page-{index+1}".encode()))
    return msg(mid, title + "\n\n".join(lines), *buttons)


def detail(mid=11, name="示例 (A)", count=35, suffix=""):
    return msg(mid, f"📁 {name}\n📖 内容统计：\n • 消息数：{count} 条\n • 总大小：1 GB"
               f"\n🔗 分享链接：\nhttps://example.invalid/?start=ignored{suffix}",
               button("📋 查看内容", b"show-data"), button("🗂 文件夹列表", b"list-B"))


def partial(mid=40, n=26, total=35):
    return msg(mid, f"✅ 当前批次发送完成\n\n已发送：{n} / {total} 条消息\n点击下方按钮查看下一组文件 ↓",
               button("➡️ 点击查看下一组", b"next-data"), button("📍 1-26/35 跳转", b"jump"),
               button("📁 文件夹详情", b"details"), button("🗂 文件夹列表", b"list-C"))


def terminal(mid=52, total=35):
    return msg(mid, f"✅ 文件夹内容发送完成\n\n共发送 {total} 条消息",
               button("📍 27-35/35 跳转", b"jump"), button("📁 文件夹详情", b"details"),
               button("🗂 文件夹列表", b"list-D"))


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
        self.user = tl.User(BOT, username=HANDLE[1:], bot=True, first_name="妙妙屋 【严】 选bot")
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


def scan(client, **kwargs):
    return asyncio.run(engine.scan_folders(client, HANDLE, (FOLDER,), expected_bot_id=BOT, **kwargs))


def catalog(client):
    return asyncio.run(engine.list_folders(client, HANDLE))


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


def test_single_folder_trial_26_then_35_ignores_ad_albums_and_stops_at_terminal():
    # 35 regular video messages, and two separate sponsor albums interleaved.
    first = [video(mid) for mid in range(12, 38)]
    last = [video(mid) for mid in range(41, 50)]
    c = Client([page()], [detail()],
               [*first, photo(38, group=99), photo(39, "赞助奖励", group=99), partial()],
               [*last, photo(50, "赞助", group=100), photo(51, group=100), terminal()])
    status = []
    result = scan(c, progress=status.append)
    assert result.completed == (FOLDER,) and result.received == 35
    assert result.filtered == 4 and result.filtered_groups == 2
    assert [item.message_id for item in result.items] == [m.id for m in first + last]
    assert result.items[0] == engine.Item(FOLDER, 12, None, 10, "video", "sample-12.mp4", 12)
    assert sum(item.size for item in result.items) == 350
    assert status[-2:] == ["Bot 已发送：26/35 条", "Bot 已发送：35/35 条"]
    assert c.actions == ["/start", (11, b"list-A"), (11, b"choice-1-1"), (11, b"show-data"),
                         (40, b"next-data")]


def test_second_page_selection_edited_batch_panels_and_custom_filter():
    chosen = engine.Folder(2, "示例 (A)", 35, 2)
    c = Client([page(total=2, pages=2, rows=[(1, "其他", 5)])],
               [page(11, 2, 2, 2, [(2, chosen.name, 35)])], [detail()],
               [video(12, group=7), photo(13, "赞助"), partial(11)],
               [video(14, "Promo", group=7), video(15, "promo"), video(16, media_id=12),
                video(17, media_id=12), terminal(11)])
    result = asyncio.run(engine.scan_folders(c, HANDLE, (chosen,), (" pROMo ",), expected_bot_id=BOT))
    assert [i.message_id for i in result.items] == [13, 16]
    assert result.items[0].size == 100 and result.items[0].kind == "photo"
    assert result.filtered == 3 and result.filtered_groups == 2
    assert c.actions[-3:] == [(11, b"choice-2-2"), (11, b"show-data"), (11, b"next-data")]


def test_unreadable_size_is_unknown_protected_or_ephemeral_media_not_preserved():
    short = video(13)
    short.media.ttl_seconds = 10
    c = Client([page()], [detail()], [video(12, size=0), short, video(14, noforwards=True),
               msg(15, "链接预览", media=tl.MessageMediaWebPage(tl.WebPageEmpty(1))), terminal()])
    result = scan(c)
    assert [i.message_id for i in result.items] == [12] and result.items[0].size is None


@pytest.mark.parametrize("bad_handle", ["", "xyz", "https://example.invalid", "@bot?a=secret",
                                        "123456", "@one", "@1234", "@ok_bot\n/start"])
def test_handle_must_be_explicit(bad_handle):
    c = Client()
    with pytest.raises(engine.BotError):
        asyncio.run(engine.list_folders(c, bad_handle))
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
        asyncio.run(engine.scan_folders(c, HANDLE, selection, expected_bot_id=BOT))
    assert not c.actions


@pytest.mark.parametrize("invalid", [
    tl.KeyboardInlineButton("查看内容", tl.InlineButtonTypeUrl("https://example.invalid")),
    tl.KeyboardInlineButton("查看内容", tl.InlineButtonTypeCallback(b"secret", requires_password=True)),
    button("查看内容（扣费）", b"buy"), button("其他", b"unknown"), button("查看内容", b""),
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
    c.welcome.reply_markup.rows[0].buttons.append(button("文件夹列表", b"changed"))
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
    c = Client([msg(12, "其他菜单", button("下一页", b"ignored"))])
    c.answer = tl.messages.BotCallbackAnswer(0, alert=True)
    with pytest.raises(engine.BotError, match="非预期菜单|无法识别文件夹列表"):
        catalog(c)
    assert c.actions == ["/start", (11, b"list-A")]


def test_opening_folder_still_stops_on_unknown_alert_text():
    class FolderAlertClient(Client):
        async def __call__(self, request):
            self.answer = (tl.messages.BotCallbackAnswer(0)
                           if request.data == b"list-A"
                           else tl.messages.BotCallbackAnswer(0, alert=True, message="请人工处理"))
            return await super().__call__(request)

    c = FolderAlertClient([page()], [detail()])
    with pytest.raises(engine.BotError, match="需要核对"):
        scan(c)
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
        steps.append([*[video(i) for i in range(12, 25)], terminal(25, count)])
    c = Client(*steps)
    c.answer = tl.messages.BotCallbackAnswer(0, native_ui=True, alert=True)
    result = asyncio.run(engine.scan_folders(c, HANDLE, (chosen,), expected_bot_id=BOT))
    assert result.completed == (chosen,) and result.received == count
    assert len(result.items) == count
    expected = [b"list-A", b"choice-1-2", b"show-data"] + ([b"next-data"] if two_batches else [])
    assert [action[1] for action in c.actions[1:]] == expected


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
    for bad in [msg(11, "unknown", button("文件夹列表", b"list")), outgoing, foreign]:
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
                                   partial(50, 35), terminal(50, 34), msg(50, "✅ 文件夹内容发送完成")])
def test_nonadvancing_or_conflicting_batch_progress_stops_without_a_second_next(panel):
    c = Client([page()], [detail()], [video(12), partial()], [video(41), panel])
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


def test_cancel_before_a_click():
    c = Client([page()], [detail()], [video(12), partial()])
    with pytest.raises(engine.BotError, match="已停止"):
        scan(c, cancelled=lambda: len(c.actions) >= 4)
    assert c.actions[-1] == (11, b"show-data")


def test_text_sponsor_button_not_opened_or_mistaken_for_control():
    ad = msg(13, "赞助", tl.KeyboardInlineButton("了解", tl.InlineButtonTypeUrl("https://example.invalid")))
    c = Client([page()], [detail()], [video(12), ad, terminal()])
    result = scan(c)
    assert result.filtered_groups == 1 and result.filtered == 0
    assert [i.message_id for i in result.items] == [12]
    assert len(c.actions) == 4


def test_edited_terminal_rechecks_late_album_member_before_counting():
    c = Client([page()], [detail()], [photo(12, group=1), terminal(11)])
    def late_caption(client, ids, limit):
        if ids == 11 and len(client.actions) == 4:
            client.rows[13] = photo(13, "赞助", group=1)
    c.before_read = late_caption
    result = scan(c)
    assert not result.items and result.filtered == 2


def test_contradictory_terminal_does_not_advance_or_report_completion():
    end = terminal()
    end.reply_markup.rows[0].buttons.append(button("点击查看下一组", b"unknown"))
    c = Client([page()], [detail()], [video(12), end])
    with pytest.raises(engine.BotError, match="下一组"):
        scan(c)
    assert len(c.actions) == 4
