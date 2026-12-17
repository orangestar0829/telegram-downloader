"""Archive support for the Bot: metadata and synthetic transfers only."""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from telethon import types as tl

from tests.test_bot_session import Chat, OTHER, SECOND, scan as scan_into_state
from tests.test_bot_scan import (
    BOT, FOLDER, NOW, Client, detail, msg, page, partial, scan, single_batch, terminal, video,
)
from tests.test_bot_queue import Session
from tgdl import bot_session, bot_scan as engine, bot_queue as queue, temp_cleanup
from tgdl.bot_state import BotState
from tgdl.downloader import classify_message
from tgdl.bot_page import BotPage, size_text


@pytest.fixture(autouse=True)
def fast_poll(monkeypatch):
    monkeypatch.setattr(engine, "_POLL_SECONDS", 0)
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 1)


def archive(mid, text="", *, name="example.zip", mime="application/zip",
            size=3 * 2**30 + 123, group=None, attrs=(), media_id=None):
    document = tl.Document(media_id or mid, 1, b"fixture", NOW, mime, size, 2,
                           [tl.DocumentAttributeFilename(name), *attrs])
    return msg(mid, text, media=tl.MessageMediaDocument(document=document), grouped_id=group)


def test_complete_batch_counts_24_media_and_four_archives_before_filtering():
    rows = [video(i) for i in range(12, 36)]
    rows += [archive(36), archive(37, name="backup.RAR", mime="application/x-rar-compressed"),
             archive(38, name="images.7z", mime="application/octet-stream"),
             archive(39, "赞助")]
    chat, folder = single_batch(28, *rows)
    result = scan(chat, folder=folder, keywords=("赞助",))
    assert result.received == 28 and result.filtered == 1
    assert [(x.message_id, x.archive_suffix) for x in result.items if x.kind == "archive"] == [
        (36, ".zip"), (37, ".rar"), (38, ".7z")]
    assert all(x.size > 2**31 for x in result.items if x.kind == "archive")
    assert classify_message(rows[24]) is None  # Do not alter channel/manual preferences.
    assert len(chat.actions) == 4


@pytest.mark.parametrize("options", [
    {"size": 0},
    {"size": -1},
    {"size": 2**63},
    {"name": ""},
    {"name": "image.zip.exe"},
    {"name": "../image.zip"},
    {"name": "image.zip "},
    {"name": "image.tar", "mime": "application/x-tar"},
    {"name": "image.rar", "mime": "image/png"},
    {"name": "image.7z", "mime": "application/zip"},
    {"attrs": (tl.DocumentAttributeAnimated(),)},
    {"attrs": (tl.DocumentAttributeFilename("other.zip"),)},
])
def test_unverifiable_archive_counts_as_reference_but_does_not_enter_downloads(options):
    chat, folder = single_batch(2, video(12), archive(13, **options))
    result = scan(chat, folder=folder)
    assert result.received == 2 and result.count_only == 1
    assert [i.message_id for i in result.items] == [12]
    assert len(chat.actions) == 4


def test_out_of_window_and_non_file_content_never_make_up_batch_count():
    protected = archive(13)
    protected.noforwards = True
    preview = msg(14, "https://example.invalid/mock", media=tl.MessageMediaWebPage(tl.WebPageEmpty(111)))
    empty = msg(15, media=tl.MessageMediaDocument(document=tl.DocumentEmpty(112)))
    chat, folder = single_batch(3, video(12), protected, preview, empty, msg(16, "只是文字"))
    chat.rows[8] = archive(8)
    with pytest.raises(engine.BotError, match="核实到 2 条媒体或其他文件"):
        scan(chat, folder=folder)


def test_count_only_reference_does_not_override_payment_stop():
    file = archive(13, "请先验证身份", name="notes.pdf", mime="application/pdf")
    file.paid_message_stars = 3
    chat, folder = single_batch(2, video(12), file)
    with pytest.raises(engine.BotError, match="付费"):
        scan(chat, folder=folder)
    assert len(chat.actions) == 4


def test_repeated_message_id_cannot_make_up_count_but_distinct_posts_can(monkeypatch):
    chat, folder = single_batch(2, archive(12, name="source.tar", mime="application/x-tar"))
    fetch = chat.get_messages

    async def duplicate(*args, **kwargs):
        rows = await fetch(*args, **kwargs)
        if kwargs.get("limit") and 12 in [row.id for row in rows]:
            rows.append(rows[-1])
        return rows

    monkeypatch.setattr(chat, "get_messages", duplicate)
    with pytest.raises(engine.BotError, match="过期.*回复"):
        scan(chat, folder=folder)
    chat, folder = single_batch(2, archive(12, media_id=300), archive(13, media_id=300))
    result = scan(chat, folder=folder)
    assert result.received == 2 and [i.message_id for i in result.items] == [12]


def test_sponsor_on_archive_member_removes_whole_document_album():
    chat, folder = single_batch(3, archive(12, group=4), archive(13, "赞助", group=4), video(14))
    result = scan(chat, folder=folder, keywords=("赞助",))
    assert result.received == 3 and result.filtered == 2 and result.filtered_groups == 1
    assert [i.message_id for i in result.items] == [14]


def test_late_unsupported_album_member_only_counts_and_never_enters_queue():
    first = [archive(12, group=9), *[video(i) for i in range(13, 38)]]
    last = [archive(41, group=9, name="notes.pdf", mime="application/pdf"),
            *[video(i) for i in range(42, 50)]]
    chat = Client([page()], [detail()], [*first, partial()], [*last, terminal()])
    manifest = scan(chat)
    assert manifest.received == 35 and manifest.count_only == 2 and len(manifest.items) == 33
    assert not any(i.grouped_id == 9 for i in manifest.items + manifest.album_members)
    assert chat.actions[-1] == (40, b"next-data")


def test_saved_folder_keeps_archive_suffix_and_never_its_remote_name(tmp_path, monkeypatch):
    monkeypatch.setattr(bot_session, "data_dir", lambda: tmp_path)
    chat = Chat(SECOND, start=200)
    chat.script[-1][0] = archive(229, name="fixture-archive-name.zip")
    outcome, seen, _, _ = scan_into_state(chat, (SECOND,))
    assert outcome.finished == 1
    _, _, _, results = BotState(tmp_path, "default", BOT).load()
    saved = results["第二页目录"].manifest
    assert [(x.archive_suffix, x.file_name, x.size, x.message_day, x.media_suffix)
            for x in saved.items if x.kind == "archive"] == [
        (".zip", "", 3 * 2**30 + 123, NOW.strftime("%Y%m%d"), ".zip")]
    assert b"fixture-archive-name" not in (tmp_path / "accounts/default/bot-state.json").read_bytes()


def test_saved_count_only_folder_never_offers_its_payload(tmp_path, monkeypatch):
    monkeypatch.setattr(bot_session, "data_dir", lambda: tmp_path)
    chat = Chat(OTHER)
    chat.script[-1][0] = archive(102, name="notes.pdf", mime="application/pdf", size=0)
    _, seen, _, _ = scan_into_state(chat, (OTHER,))
    saved = BotState(tmp_path, "default", BOT).load()[3]["未选目录"].manifest
    for manifest in (seen[0].manifest, saved):
        assert manifest.completed == (OTHER,) and manifest.received == manifest.count_only == 1
        assert not manifest.items and not manifest.album_members and manifest.filtered == 0


def test_explicit_archive_ticket_native_publish_and_mutation_fences(tmp_path, monkeypatch):
    monkeypatch.setattr(queue, "data_dir", lambda: tmp_path / "state")
    monkeypatch.setattr(queue.shutil, "disk_usage",
                        lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + 4))
    session = Session(tmp_path)
    original = archive(9, size=4)
    ticket = session.ticket(video(8), original, select=[1])
    item, = ticket.selected_items
    bad = [archive(9, name="a.rar", mime="application/vnd.rar", size=4),
           archive(9, name="a.zip.exe", size=4),
           archive(9, "赞助", size=4),
           archive(9, "请先验证", size=4),
           archive(9, size=8), archive(9, size=4, media_id=77)]
    paid = archive(9, size=4)
    paid.paid_message_stars = 5
    bad.append(paid)
    for edited in bad:
        with pytest.raises(engine.BotError):
            queue._verify(edited, BOT, item, ticket.keywords)
    assert session.run(ticket) == queue.DownloadReport(1, 0, 0, 0)
    assert session.transfers == [9]
    assert (tmp_path / "output/Bot/777/3-2/archives/archive_9.zip").read_bytes() == b"data"


def test_large_archive_counts_as_large_for_admission_without_allocating_it(tmp_path, monkeypatch):
    large = 3 * 2**30 + 123
    monkeypatch.setattr(queue.shutil, "disk_usage",
                        lambda _: SimpleNamespace(free=queue.MIN_FREE_BYTES + large - 1))
    session = Session(tmp_path)
    item, = session.ticket(archive(9, size=large)).selected_items
    with pytest.raises(engine.BotError, match="可用空间"):
        queue._destination(tmp_path / "output", ("Bot", str(BOT)), item)
    assert session.transfers == []


def test_archives_start_unticked_and_only_an_explicit_choice_includes_them():
    page = object.__new__(BotPage)
    page._render_items = page._render_footer = Mock()
    page.excluded, page.included, page.handing_off = set(), set(), set()
    page.pending = page.downloaded = frozenset()
    items = tuple(engine.item_from_message(FOLDER, m) for m in (video(10), archive(11), archive(12)))
    page._visible_items = lambda: (None, items)
    assert [i.message_id for i in page._selected_items()] == [10]
    assert page._item_state(items[1]) == (True, False, "需手动勾")
    page.included.add((items[2].kind, items[2].media_id))
    assert [i.message_id for i in page._selected_items()] == [10, 12]
    page._tick_items(False)
    assert page._selected_items() == ()
    page._tick_items(True)
    assert [i.message_id for i in page._selected_items()] == [10, 11, 12]
    assert size_text(page._selected_items()).endswith("GiB")


def test_owned_bot_archive_stage_reclaims_only_after_unlock(tmp_path):
    leaf = tmp_path / "Bot/777/1-1/archives"
    stage = temp_cleanup.temporary_root(leaf) / "tgdl-crashed"
    stage.mkdir(parents=True)
    final = leaf / "archive_9.zip"
    final.write_bytes(b"finished")
    with temp_cleanup.own_temporary(stage):
        (stage / "data.zip").write_bytes(b"unfinished")
        active = temp_cleanup.inspect_cleanup(None, tmp_path)
        assert active.active == 1 and active.deleted == 0
    report = temp_cleanup.inspect_cleanup(None, tmp_path)
    assert report.deleted == 1 and not stage.exists()
    assert final.read_bytes() == b"finished"
