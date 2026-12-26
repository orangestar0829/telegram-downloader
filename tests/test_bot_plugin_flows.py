"""End-to-end, in-memory exercises of the host with distinct inert vocabularies."""
import asyncio
import threading
from types import SimpleNamespace

import pytest
from telethon import types as tl

from tests.bot_fixtures import DEMO, make, rules
from tests.test_bot_session import App
from tests.test_bot_scan import BOT, HANDLE, Client, button, msg, photo, single_batch, sponsor_caption, video
from tests.test_bot_queue import Session, _msg
from tgdl import bot_session, bot_scan as engine, bot_queue as queue
from tgdl.bot_rules import RulesError
from tgdl.bot_state import BotState
from tgdl.bot_session import run_queued_batch
from tgdl.manual_queue import ManualQueue


def english(**changes):
    return make({
        "format": 2, "name": "Public fixture", "bot_id": "777", "display_name": "Reading room",
        "flow": "folder_menu",
        "menu": dict(welcome="Reading room", folders_button="Shelves", next_page_button="Continue list",
                     view_button="Send files", next_batch_button="More files", batch_title="Sending",
                     done_title="Delivered"),
        "patterns": dict(page="Entries={total};page={page}of{pages}", row="#{number} | {name} | {count} items",
                         detail="Files={count}", progress="Shared {sent} of {total} files",
                         done="Total {total} files", jump="From {first} to {last} of {total}"),
        "ads": {"keywords": ["Sponsor", "Promo"]},
    } | changes)


class Library(Client):
    """Two pages, local row numbers, media ad, unfamiliar toast text."""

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
        notice = "New toast, please verify" if request.data in (b"send", b"next") else "Working"
        self.answer = tl.messages.BotCallbackAnswer(0, message=notice)
        return await super().__call__(request)


@pytest.fixture(autouse=True)
def quick(monkeypatch, tmp_path):
    monkeypatch.setattr(engine, "_POLL_SECONDS", 0)
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 0.5)
    monkeypatch.setattr(bot_session, "data_dir", lambda: tmp_path)


def test_second_vocabulary_catalog_progress_ad_and_ending_with_unknown_toast(tmp_path):
    package = english()
    catalog = asyncio.run(engine.list_folders(Library(listing=True), HANDLE, rules=package))
    assert [f.name for f in catalog.folders] == ["Maps", "Photos"]
    chat = Library()
    app = App(chat)
    seen = []
    ctx = bot_session.BotContext("default", package, HANDLE, package.ad_keywords, "Public fixture")
    outcome = bot_session.scan(app, ctx, user=123, catalog=catalog, folders=catalog.folders,
                               status=lambda *_: None, cancel=threading.Event(), on_folder=seen.append).result()
    assert outcome.finished == 2 and not chat.script
    assert [i.message_id for r in seen for i in r.manifest.items] == [104, 202]
    assert seen[0].manifest.filtered == 1 and sum(r.manifest.received for r in seen) == 3
    assert chat.actions == ["/start", (101, b"index"), (101, b"one"), (101, b"send"), (103, b"next"),
                            "/start", (201, b"index"), (201, b"more"), (201, b"one"), (201, b"send")]
    assert len(BotState(tmp_path, "default", BOT).load()[3]) == 2


def test_numeric_identity_before_start_and_strict_action_budget(monkeypatch):
    chat = Library(listing=True)
    chat.user.id += 1
    with pytest.raises(engine.BotError, match="身份"):
        asyncio.run(engine.list_folders(chat, HANDLE, rules=english()))
    assert not chat.actions
    monkeypatch.setattr(engine, "MAX_ACTIONS", 1)
    chat = Library(listing=True)
    with pytest.raises(engine.BotError):
        asyncio.run(engine.list_folders(chat, HANDLE, rules=english()))
    assert chat.actions == ["/start"]
    monkeypatch.setattr(engine, "MAX_ACTIONS", 30)
    monkeypatch.setattr(engine, "MAX_PAGES", 1)
    chat = Library(listing=True)
    with pytest.raises(engine.BotError):
        asyncio.run(engine.list_folders(chat, HANDLE, rules=english()))
    assert chat.actions == ["/start", (101, b"index")]


def accept(store, ticket, raw=None):
    return store.accept(queue.SOURCE_KEY, ticket.account_id, "Example",
                        queue.pack_ticket(ticket) if raw is None else raw,
                        len(ticket.selected_items), hints=queue.naming_hints(ticket))


def test_queued_files_download_without_any_rules_file(tmp_path, monkeypatch):
    root = tmp_path / "state"
    monkeypatch.setattr(queue, "data_dir", lambda: root)
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    session = Session(tmp_path)
    session.account = "a"
    store = ManualQueue(root / "manual.sqlite3")
    row = accept(store, session.ticket(_msg(12, 902)))
    assert not (root / "bots").exists()
    report = asyncio.run(run_queued_batch(row, store, session, session.settings, slots=session.slots))
    assert report.downloaded == 1 and not report.remaining and not report.error


def test_very_old_ticket_without_checks_pauses_offline(tmp_path, monkeypatch):
    root = tmp_path / "state"
    monkeypatch.setattr(queue, "data_dir", lambda: root)
    session = Session(tmp_path)
    store = ManualQueue(root / "manual.sqlite3")
    raw = queue.pack_ticket(session.ticket(_msg(12)))
    raw["version"] = 1
    row = accept(store, session.ticket(_msg(12)), raw)
    report = asyncio.run(run_queued_batch(row, store, session, session.settings, slots=session.slots))
    assert "暂停" in report.error and report.remaining == 1 and not session.transfers


def test_stable_dedup_keeps_shared_identity_but_separates_old_plugin_history(tmp_path, monkeypatch):
    monkeypatch.setattr(queue, "data_dir", lambda: tmp_path / "data")
    monkeypatch.setattr(queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    session = Session(tmp_path)
    old = session.ticket(_msg(10, 1234))
    assert queue.naming_hints(old)[0][0] == queue._digest([session.me, 777, "video", 1234])
    assert session.run(old).downloaded == 1
    legacy_scope = queue._digest(["a", session.me, 777])
    assert (tmp_path / "data/bots/history" / f"downloads-{legacy_scope}.sqlite3").is_file()
    again = session.ticket(_msg(11, 1234))
    assert queue.naming_hints(again) == queue.naming_hints(old) and session.run(again).skipped == 1
    separate = session.ticket(_msg(12, 1234), history="demo")
    assert queue.naming_hints(separate) != queue.naming_hints(old)
    assert session.run(separate).downloaded == 1


def test_hidden_controls_rejected_on_import():
    vocabulary = rules()
    vocabulary["menu"] = vocabulary["menu"] | {"folders_button": "B​uy"}
    with pytest.raises(RulesError):
        make(vocabulary)


@pytest.mark.parametrize("flag", ["restricted", "restriction_reason"])
def test_restricted_telegram_peer_refused_before_start(flag):
    chat = Client()
    setattr(chat.user, flag, True if flag == "restricted" else [tl.RestrictionReason("all", "test", "locked")])
    with pytest.raises(engine.BotError, match="免费 Bot"):
        asyncio.run(engine.list_folders(chat, HANDLE, rules=DEMO))
    assert chat.actions == []


def test_restricted_messages_block_scan_and_queued_revalidation():
    chat = Client()
    chat.welcome.restriction_reason = [tl.RestrictionReason("all", "test", "locked")]
    with pytest.raises(engine.BotError, match="访问受限"):
        asyncio.run(engine.list_folders(chat, HANDLE, rules=DEMO))
    assert chat.actions == ["/start"]
    media = video(20)
    media.restriction_reason = chat.welcome.restriction_reason
    with pytest.raises(engine.BotError, match="访问受限"):
        queue._verify(media, BOT, SimpleNamespace(message_id=20), ())


def test_descriptions_and_promos_are_informational_not_stops():
    chat, folder = single_batch(3, video(12, "Purchase history"), photo(13, "账号认证技术讲解"),
                                photo(14, sponsor_caption("展览预告，解锁更多花絮。")))
    result = asyncio.run(engine.scan_folders(chat, HANDLE, (folder,), rules=DEMO))
    assert [item.message_id for item in result.items] == [12, 13]
    assert result.filtered == 1
