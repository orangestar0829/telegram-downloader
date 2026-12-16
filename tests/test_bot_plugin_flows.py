"""End-to-end, in-memory exercises of the host with distinct inert vocabularies."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon import types as tl

from tests.bot_fixtures import DEMO, enabled, plugin, rules
from tests.test_miaomiao_bot import (
    BOT, HANDLE, Client, ContentNoticeClient, button, msg, photo, single_batch, sponsor_caption, video,
)
from tests.test_miaomiao_queue import Session, _msg
from tgdl import miaomiao_batch as batch, miaomiao_bot as engine, miaomiao_queue as queue
from tgdl.bot_rules import PluginError
from tgdl.manual_queue import ManualQueue
from tgdl.miaomiao_bridge import run_queued_batch


def english(**limits):
    return plugin({
        "menu": dict(welcome="Reading room", stats="Collection index", folders="Shelves",
                     next_page="Continue list", detail="Shelf inventory", view="Send files",
                     next_batch="More files", next_cue="More", progress="Sending",
                     complete="Delivered", next_hint="Proceed below",
                     details_button="Info", favorite="Pin"),
        "formats": dict(page=["Entries={total};page={page}of{pages}"],
                        row=["#{number} | {name} | {count} items"], detail=["Files={count}"],
                        progress=["Shared {sent} of {total} files"], complete=["Total {total} files"],
                        jump=["From {first} to {last} of {total}"]),
        "limits": dict(pages=2, batches=2, folders=2, actions=30, seconds=120) | limits,
        "notices": ["Working"], "default_filters": ["Promo"], "ad_labels": ["Sponsor"],
        "ad_heading": "Sponsor offer", "ad_footers": ["Sponsor details"], "ad_link": "Learn more",
    }, name="Public fixture", plugin_id="example_two", expected_display_name="Reading room")


class Library(Client):
    """Two pages, local row numbers, media ad, unfamiliar non-authorizing toast."""

    def __init__(self, *, listing=False):
        super().__init__()
        self.user.first_name = "Reading room"
        self.rows = {}
        self.starts = 0

        def shelf(mid, page):
            name = "Maps" if page == 1 else "Photos"
            count = 2 if page == 1 else 1
            return [msg(mid, f"Shelves\nEntries=2;page={page}of2\n#1 | {name} | {count} items",
                        button("1", b"one"), *([button("Continue list", b"more")] if page == 1 else []))]

        def detail(mid, name, count):
            return [msg(mid, f"{name}\nShelf inventory\nFiles={count}", button("Send files", b"send"))]

        def final(mid, count):
            return msg(mid, f"Delivered\nTotal {count} files",
                       button(f"From {count} to {count} of {count}", b"ignored"),
                       button("Info", b"ignored"), button("Pin", b"ignored"), button("Shelves", b"back"))

        self.script = [shelf(101, 1), shelf(101, 2)] if listing else [
            shelf(101, 1), detail(101, "Maps", 2),
            [photo(102, "Sponsor offer\nLearn more\nSponsor details"),
             msg(103, "Sending\nShared 1 of 2 files\nProceed below",
                 button("More files", b"next"), button("From 1 to 1 of 2", b"ignored"),
                 button("Info", b"ignored"), button("Shelves", b"back"))],
            [video(104), final(105, 2)],
            shelf(201, 1), shelf(201, 2), detail(201, "Photos", 1), [photo(202), final(203, 1)],
        ]

    async def get_me(self):
        return SimpleNamespace(id=123)

    async def send_message(self, peer, text):
        assert peer is self.user and text == "/start"
        self.starts += 1
        self.actions.append(text)
        mid = self.starts * 100
        self.rows[mid] = msg(mid, text, out=True)
        self.rows[mid + 1] = msg(mid + 1, "Reading room\nCollection index", button("Shelves", b"index"))
        return self.rows[mid]

    async def __call__(self, request):
        notice = "New toast" if request.data in (b"send", b"next") else "Working"
        self.answer = tl.messages.BotCallbackAnswer(0, message=notice)
        return await super().__call__(request)


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(engine, "_POLL_SECONDS", 0)
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 0.5)


def test_second_protocol_catalog_progress_ad_and_ending_with_unknown_toast(tmp_path):
    package = english()
    catalog = asyncio.run(engine.list_folders(Library(listing=True), HANDLE, plugin=package))
    assert [f.name for f in catalog.folders] == ["Maps", "Photos"]
    saved = []
    chat = Library()
    options = dict(bot_username=HANDLE, catalog=catalog, selected=catalog.folders,
                   keywords=("Promo",), account_id="a", telegram_id=123,
                   generation=1, checkpoint_dir=tmp_path, plugin=package)
    result = asyncio.run(batch.scan_selected(chat, expected_bot_id=BOT, on_checkpoint=saved.append, **options))
    assert not result.error and not chat.script
    assert [len(x.folders) for x in saved] == [1, 2]
    assert [i.message_id for i in result.manifest.items] == [104, 202]
    assert result.manifest.filtered == 1 and result.manifest.received == 3
    assert chat.actions == ["/start", (101, b"index"), (101, b"one"), (101, b"send"), (103, b"next"),
                            "/start", (201, b"index"), (201, b"more"), (201, b"one"), (201, b"send")]
    assert batch.restore_batch(**options).plugin_pin == package.pin
    assert batch.restore_batch(**(options | {"plugin": english(actions=29)})) is None


def test_numeric_identity_before_start_and_strict_action_budget():
    chat = Library(listing=True)
    chat.user.id += 1
    with pytest.raises(engine.BotError, match="身份"):
        asyncio.run(engine.list_folders(chat, HANDLE, plugin=english()))
    assert not chat.actions
    chat = Library(listing=True)
    with pytest.raises(engine.BotError):
        asyncio.run(engine.list_folders(chat, HANDLE, plugin=english(actions=1)))
    assert chat.actions == ["/start"]
    chat = Library(listing=True)
    with pytest.raises(engine.BotError):
        asyncio.run(engine.list_folders(chat, HANDLE, plugin=english(pages=1)))
    assert chat.actions == ["/start", (101, b"index")]


def test_configurable_ad_link_cannot_exempt_gates():
    package = plugin(rules() | {"ad_link": "请先完成验证"})
    with pytest.raises(engine.BotError):
        engine._sponsor_notice(photo(12, "【示例】赞助通知\n请先完成验证\n【赞助领取示例】"), package.rules)


def accept(store, ticket, raw=None):
    return store.accept(queue.SOURCE_KEY, ticket.account_id, "Example",
                        queue.pack_ticket(ticket) if raw is None else raw,
                        len(ticket.selected_items), hints=queue.naming_hints(ticket))


@pytest.mark.parametrize("change", ["disabled", "missing", "changed", "switched", "legacy", "unsupported"])
def test_queue_pauses_offline_until_explicit_matching_version(tmp_path, monkeypatch, change):
    root = tmp_path / "state"
    monkeypatch.setattr(queue, "data_dir", lambda: root)
    prefs = enabled(root, "a", DEMO)
    session = Session(tmp_path)
    ticket = session.ticket(_msg(12))
    store = ManualQueue(root / "manual.sqlite3")
    raw = queue.pack_ticket(ticket)
    if change == "legacy":
        raw["version"] = 1
        raw.pop("plugin")
    elif change == "unsupported":
        raw["plugin"]["rule_schema_version"] += 1
    batch_row = accept(store, ticket, raw)
    path = prefs.store.root / "demo" / "1.0.0" / "rules.json"
    if change == "disabled":
        prefs.disable()
    elif change == "switched":
        enabled(root, "a", plugin(plugin_version="1.1.0"))
    elif change == "missing":
        path.unlink()
    elif change == "changed":
        path.write_bytes(path.read_bytes() + b" ")
    session.get_me = AsyncMock(side_effect=AssertionError("must pause before talking to Telegram"))
    report = asyncio.run(run_queued_batch(batch_row, store, session, session.settings, slots=session.slots))
    assert "暂停" in report.error and report.remaining == 1 and report.failed == 0
    assert not report.downloaded and not report.skipped and not session.transfers
    assert len(store.remaining(batch_row)) == 1
    session.get_me.assert_not_called()


def test_stable_dedup_preserves_legacy_identity_but_separates_plugins(tmp_path, monkeypatch):
    monkeypatch.setattr(queue, "data_dir", lambda: tmp_path / "data")
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    session = Session(tmp_path)
    session.plugin = plugin(plugin_id=queue.SOURCE_KEY)
    old = session.ticket(_msg(10, 1234))
    assert queue.naming_hints(old)[0][0] == queue._digest([session.me, 777, "video", 1234])
    assert session.run(old).downloaded == 1
    legacy_scope = queue._digest(["a", session.me, 777])
    assert (tmp_path / "data/miaomiao" / f"downloads-{legacy_scope}.sqlite3").is_file()
    session.plugin = plugin(plugin_id=queue.SOURCE_KEY, plugin_version="2.0.0")
    upgraded = session.ticket(_msg(11, 1234))
    assert queue.naming_hints(upgraded) == queue.naming_hints(old)
    assert session.run(upgraded).skipped == 1
    session.plugin = DEMO
    different = session.ticket(_msg(12, 1234))
    assert queue.naming_hints(different) != queue.naming_hints(old)
    assert session.run(different).downloaded == 1


def test_pause_after_claim_before_transfer_and_resume_with_original_pin(tmp_path, monkeypatch):
    root = tmp_path / "state"
    monkeypatch.setattr(queue, "data_dir", lambda: root)
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    prefs = enabled(root, "a", DEMO)
    session = Session(tmp_path)
    session.account = "a"
    store = ManualQueue(root / "manual.sqlite3")
    row = accept(store, session.ticket(_msg(12, 902)))
    original = session.get_messages

    async def disable_during_fetch(*args, **kwargs):
        messages = await original(*args, **kwargs)
        prefs.disable()
        return messages

    def consume():
        return asyncio.run(run_queued_batch(row, store, session, session.settings, slots=session.slots))

    session.get_messages = disable_during_fetch
    report = consume()
    assert "暂停" in report.error and not report.failed and report.remaining == 1
    assert session.fetches and not session.transfers and len(store.remaining(row)) == 1
    assert not session.slots.base_in_use("a")
    session.get_messages = original
    prefs.enable(DEMO.pin)
    report = consume()
    assert report.downloaded == 1 and not report.remaining and not report.error
    assert session.transfers == [902] and not store.remaining(row)


@pytest.mark.parametrize("unsafe", [
    "Buy access", "Purchase", "PAY now", "Verify identity", "Restricted", "Access denied",
    "Subscribe", "会员专享", "登录后查看", "身份核验", "确认授权",
])
def test_unsafe_action_label_rejected_before_sending_callback(unsafe):
    vocabulary = rules()
    vocabulary["menu"]["folders"] = unsafe
    chat = Client()
    chat.welcome = msg(11, "示例资料库\n示例摘要", button(unsafe, b"action"))
    with pytest.raises(engine.BotError, match="付款|付费"):
        asyncio.run(engine.list_folders(chat, HANDLE, plugin=plugin(vocabulary)))
    assert chat.actions == ["/start"]


def test_hidden_controls_rejected_on_import_and_in_menu_body():
    vocabulary = rules()
    vocabulary["menu"]["folders"] = "B\u200buy"
    with pytest.raises(PluginError):
        plugin(vocabulary)
    with pytest.raises(engine.BotError):
        engine._check_panel(msg(11, "示例资料库\nB\u200buy"), DEMO.rules)


@pytest.mark.parametrize("flag", ["restricted", "restriction_reason"])
def test_restricted_telegram_peer_refused_before_start(flag):
    chat = Client()
    setattr(chat.user, flag, True if flag == "restricted" else [tl.RestrictionReason("all", "test", "locked")])
    with pytest.raises(engine.BotError, match="免费 Bot"):
        asyncio.run(engine.list_folders(chat, HANDLE, plugin=DEMO))
    assert chat.actions == []


def test_restricted_messages_block_scan_and_queued_revalidation():
    chat = Client()
    chat.welcome.restriction_reason = [tl.RestrictionReason("all", "test", "locked")]
    with pytest.raises(engine.BotError, match="访问受限"):
        asyncio.run(engine.list_folders(chat, HANDLE, plugin=DEMO))
    assert chat.actions == ["/start"]
    media = video(20)
    media.restriction_reason = chat.welcome.restriction_reason
    with pytest.raises(engine.BotError, match="访问受限"):
        queue._verify(media, BOT, SimpleNamespace(message_id=20), (), DEMO.rules)


def test_balance_line_is_specific_to_declared_welcome_and_cannot_hide_actions():
    with pytest.raises(PluginError):
        plugin(rules() | {"balance_label": "请先付款"})
    panel = msg(11, "示例资料库\n💰 账户金币结余：42")
    engine._check_panel(panel, DEMO.rules)
    for text in ("资料目录\n💰 账户金币结余：42", "示例资料库\n💰 账户金币结余：42 请先付款",
                 "示例资料库\n账户金币结余：1\n账户金币结余：2", "示例资料库\n💰 账户金币结余：1\nBuy access"):
        with pytest.raises(engine.BotError):
            engine._check_panel(msg(11, text), DEMO.rules)
    with pytest.raises(engine.BotError):
        engine._check_panel(panel, english().rules)


@pytest.mark.parametrize("warning", [
    "Access restricted", "Purchase access to continue", "请先完成认证", "Please sign in",
])
@pytest.mark.parametrize("carrier", ["text", "ad", "media", "ad-media", "receipt", "queue"])
def test_explicit_gate_cannot_be_approved_by_plugin_or_filter(warning, carrier):
    vocabulary = rules()
    vocabulary["notices"].append(warning)
    package = plugin(vocabulary)
    if carrier == "queue":
        message = _msg(20, text=warning)
        item = engine.item_from_message(engine.Folder(1, "Demo", 1, 1), message)
        with pytest.raises(engine.BotError, match="已停止"):
            queue._verify(message, BOT, item, (), package.rules)
        return

    rows = [video(12)]
    if carrier in ("text", "ad"):
        rows.append(msg(13, warning if carrier == "text" else "赞助\n" + warning))
    elif carrier == "media":
        rows = [video(12, warning)]
    elif carrier == "ad-media":
        rows = [photo(12, sponsor_caption("展览预告，解锁花絮。\n" + warning))]
    chat, folder = single_batch(1, *rows)
    if carrier == "receipt":
        chat = ContentNoticeClient(*chat.script, answer=tl.messages.BotCallbackAnswer(0, message=warning))
    with pytest.raises(engine.BotError, match="已停止"):
        asyncio.run(engine.scan_folders(chat, HANDLE, (folder,), plugin=package, expected_bot_id=BOT))
    assert chat.actions[-1] == (11, b"show-data") and len(chat.actions) == 4


def test_descriptions_and_passive_promos_remain_informational():
    chat, folder = single_batch(3, video(12, "Purchase history"), photo(13, "账号认证技术讲解"),
                                photo(14, sponsor_caption("展览预告，解锁更多花絮。")))
    result = asyncio.run(engine.scan_folders(chat, HANDLE, (folder,), plugin=DEMO, expected_bot_id=BOT))
    assert [item.message_id for item in result.items] == [12, 13]
    assert result.filtered == 1
