"""Offline traversal and restart tests. Every Bot, panel and item is synthetic."""
import asyncio
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from tests.bot_fixtures import DEMO, plugin
from telethon import types as tl, errors

from tests.test_miaomiao_bot import (
    BOT, HANDLE, Client, button, detail, msg, page, partial, photo, terminal, video, welcome,
)
from tgdl import miaomiao_batch as batch, miaomiao_bot as engine

ME = 222
FIRST = engine.Folder(1, "首个目录", 13, 1)
SECOND = engine.Folder(1, "第二页目录", 35, 2)
OTHER = engine.Folder(2, "未选目录", 1, 2)
CATALOG = engine.Catalog(BOT, (FIRST, SECOND, OTHER))


@pytest.fixture(autouse=True)
def fast_poll(monkeypatch):
    monkeypatch.setattr(engine, "_POLL_SECONDS", 0)
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 1)


class Chat(Client):
    def __init__(self, *planned, catalog=CATALOG, start=100):
        super().__init__()
        self.me = ME
        self.base = start
        self.starts = 0
        for index, folder in enumerate(planned):
            mid = start + 100 * index + 1
            for number in range(1, folder.page + 1):
                self.script.append([page(
                    mid, number, len(catalog.folders), catalog.folders[-1].page,
                    [(f.number, f.name, f.count) for f in catalog.folders if f.page == number],
                )])
            self.script.append([detail(mid, folder.name, folder.count)])
            if folder.count == 13:
                self.script.append([
                    *[photo(mid + n) for n in range(1, 10)],
                    *[video(mid + n) for n in range(10, 14)],
                    msg(mid + 14, "赞助 https://example.invalid/private"),
                    terminal(mid + 15, 13),
                ])
            elif folder.count == 35:
                self.script.append([
                    *[video(mid + n) for n in range(1, 25)],
                    photo(mid + 25, group=7), photo(mid + 26, "赞助", group=7),
                    partial(mid + 27),
                ])
                self.script.append([
                    *[video(mid + n) for n in range(28, 35)],
                    photo(mid + 35, "赞助", group=8), photo(mid + 36, group=8),
                    terminal(mid + 37),
                ])
            else:
                self.script.append([video(mid + 1), terminal(mid + 2, 1)])

    async def get_me(self):
        return SimpleNamespace(id=self.me)

    async def send_message(self, bot, text):
        assert bot is self.user and text == "/start"
        self.actions.append(text)
        command = self.base + self.starts * 100
        self.starts += 1
        self.rows[command] = msg(command, text, out=True)
        panel = welcome()
        panel.id = command + 1
        self.rows[panel.id] = panel
        return self.rows[command]


def options(path, **changes):
    return dict(bot_username=HANDLE, catalog=CATALOG, selected=(FIRST, SECOND),
                keywords=("赞助",), account_id="local-account", telegram_id=ME,
                generation=3, checkpoint_dir=path, plugin=DEMO) | changes


def run(chat, path, **changes):
    return asyncio.run(batch.scan_selected(chat, expected_bot_id=BOT, **options(path, **changes)))


def restore(path, **changes):
    return batch.restore_batch(**options(path, **changes))


def test_each_selected_folder_reopens_and_counts_ads_before_filtering(tmp_path):
    chat = Chat(FIRST, SECOND)
    checkpoints = []
    result = run(chat, tmp_path, on_checkpoint=checkpoints.append)
    assert not result.error and result.failed is None
    assert result.manifest.completed == (FIRST, SECOND)
    assert [part.received for part in result.folders] == [13, 35]
    assert [len(part.items) for part in result.folders] == [13, 31]
    assert [part.filtered_groups for part in result.folders] == [1, 2]
    assert [part.filtered for part in result.folders] == [0, 4]
    assert result.manifest.received == 48 and len(result.manifest.items) == 44
    assert sum(item.size for item in result.manifest.items) == 1250
    assert [len(r.folders) for r in checkpoints] == [1, 2]
    assert chat.actions == [
        "/start", (101, b"list-A"), (101, b"choice-1-1"), (101, b"show-data"),
        "/start", (201, b"list-A"), (201, b"page-2"), (201, b"choice-2-1"),
        (201, b"show-data"), (228, b"next-data"),
    ]
    saved = restore(tmp_path, generation=4)
    assert saved.generation == 4 and saved.manifest.completed == (FIRST, SECOND)
    assert not any(item.file_name for item in saved.manifest.items)
    assert len(list(tmp_path.iterdir())) == 1
    data = next(tmp_path.glob("traversal-*.sqlite3")).read_bytes()
    for secret in ("赞助", FIRST.name, HANDLE, "local-account", "sample-", "private", "show-data"):
        assert secret.encode() not in data


def test_44_explicit_choices_with_restarted_page_numbers_and_no_downloads(tmp_path):
    selected = tuple(engine.Folder(n % 10 + 1, f"目录{n}", 1, n // 10 + 1) for n in range(44))
    catalog = engine.Catalog(BOT, selected)
    chat = Chat(*selected, catalog=catalog)
    result = run(chat, tmp_path, selected=selected, catalog=catalog)
    assert not result.error and result.manifest.completed == selected
    assert len(result.folders) == len(result.manifest.items) == chat.starts == 44
    assert chat.actions[-2:] == [(4401, b"choice-5-4"), (4401, b"show-data")]
    assert len(list(tmp_path.iterdir())) == 1
    assert restore(tmp_path, selected=selected, catalog=catalog).manifest.completed == selected


def test_cross_folder_repeat_preserves_each_result_but_not_duplicate_download_entries(tmp_path):
    chat = Chat(FIRST, OTHER)
    chat.script[-1][0] = video(202, media_id=111)  # Same as a retained video in the first folder.
    result = run(chat, tmp_path, selected=(FIRST, OTHER))
    assert [len(part.items) for part in result.folders] == [13, 1]
    assert len(result.manifest.items) == 13 and result.manifest.received == 14


@pytest.mark.parametrize("selection", [(), (FIRST, FIRST), (replace(FIRST, name="已更名"),),
                                       (replace(FIRST, page=2),), (replace(FIRST, count=12),)])
def test_empty_duplicate_or_stale_selection_is_rejected_before_sending(tmp_path, selection):
    chat = Chat()
    with pytest.raises(engine.BotError):
        run(chat, tmp_path, selected=selection)
    assert not chat.actions


def test_indistinguishable_folder_names_and_excess_scope_do_not_send(tmp_path):
    chat = Chat()
    for folders in ((FIRST, replace(FIRST, page=2)),
                    tuple(engine.Folder(i, str(i), 1, 1) for i in range(1, 46))):
        with pytest.raises(engine.BotError):
            run(chat, tmp_path, catalog=engine.Catalog(BOT, folders),
                selected=folders if len(folders) > 44 else (FIRST,))
    assert not chat.actions


@pytest.mark.parametrize("change", ["count", "name", "position", "detail", "payment", "stale"])
def test_stop_on_changed_folder_or_untrusted_panel_preserves_only_prefix(tmp_path, change):
    chat = Chat(FIRST, SECOND)
    if change == "detail":
        chat.script[-3] = [detail(201, "不同的目录", SECOND.count)]
    elif change == "payment":
        chat.script[-3] = [detail(201, SECOND.name, SECOND.count, "请支付银币")]
    elif change == "stale":
        chat.script[-4] = [page(201, 1, 3, 2, [(1, FIRST.name, FIRST.count)])]
    else:
        rows = [(1, SECOND.name, 35), (2, OTHER.name, 1)]
        if change == "count":
            rows[0] = (1, SECOND.name, 36)
        if change == "name":
            rows[0] = (1, "已更名", 35)
        if change == "position":
            rows.reverse()
        chat.script[-4] = [page(201, 2, 3, 2, rows)]
    result = run(chat, tmp_path)
    assert result.error and result.failed == SECOND and result.manifest.completed == (FIRST,)
    assert restore(tmp_path).manifest.completed == (FIRST,)
    assert all(a != (201, b"show-data") for a in chat.actions)
    if change not in ("detail", "payment"):
        assert (201, b"choice-2-1") not in chat.actions


@pytest.mark.parametrize("failure", ["timeout", "flood", "verification", "replay", "incomplete"])
def test_no_retry_or_next_folder_on_uncertainty(tmp_path, failure):
    class FailingChat(Chat):
        async def __call__(self, request):
            if request.data == b"next-data":
                if failure == "timeout":
                    self.answer = asyncio.TimeoutError()
                elif failure == "flood":
                    self.answer = errors.FloodWaitError(request, capture=45)
                elif failure == "verification":
                    self.answer = tl.messages.BotCallbackAnswer(0, message="请先验证")
            return await super().__call__(request)

    chat = FailingChat(FIRST, SECOND, OTHER)
    if failure == "replay":
        chat.script[7][-1] = partial(228, 26, 35)
        chat.script[7].insert(0, video(220))
    if failure == "incomplete":
        chat.script[7].pop(0)
    result = run(chat, tmp_path, selected=CATALOG.folders)
    assert result.error and result.failed == SECOND and result.manifest.completed == (FIRST,)
    assert result.partial_received == 26 and "26/35" in result.error
    assert chat.actions.count((228, b"next-data")) == 1 and chat.starts == 2
    if failure == "flood":
        assert "45" in result.error


class TerminalNoticeChat(Chat):
    """Simulate an unfamiliar status even on the final callback, not just on View."""

    async def __call__(self, request):
        notice = "内容正在投递" if request.data in (b"show-data", b"next-data") else None
        self.answer = tl.messages.BotCallbackAnswer(0, message=notice)
        return await super().__call__(request)


def test_single_batch_unknown_notice_can_restart_from_exact_terminal(tmp_path):
    chat = TerminalNoticeChat(FIRST, OTHER)
    result = run(chat, tmp_path, selected=(FIRST, OTHER))
    assert not result.error and result.manifest.completed == (FIRST, OTHER)
    assert chat.starts == 2


def test_unrecognized_final_notice_without_jump_range_only_saves_prefix(tmp_path):
    chat = TerminalNoticeChat(FIRST, OTHER)
    chat.script[2][-1].reply_markup.rows[0].buttons.pop(0)  # No jump range.
    result = run(chat, tmp_path, selected=(FIRST, OTHER))
    assert result.manifest.completed == (FIRST,) and "回执" in result.error
    assert chat.starts == 1 and restore(tmp_path, selected=(FIRST, OTHER)).manifest.completed == (FIRST,)


def terminal_chat():
    chat = TerminalNoticeChat(SECOND, OTHER)
    # Mirror 26 + 9 raw messages: two sponsor albums of nine, 17 kept.
    chat.script[3][17:26] = [photo(i, "赞助" if i == 127 else "", group=7) for i in range(119, 128)]
    chat.script[4][:9] = [photo(i, "赞助" if i == 137 else "", group=8) for i in range(129, 138)]
    end = chat.script[4][-1]
    jump, details, folder_list = end.reply_markup.rows[0].buttons
    folder_list.text = "🗃️ 资料目录"
    end.reply_markup.rows = [
        tl.KeyboardInlineButtonRow([jump]),
        tl.KeyboardInlineButtonRow([details, button("☆ 标记", b"favorite")]),
        tl.KeyboardInlineButtonRow([folder_list]),
    ]
    return chat


def test_exact_terminal_checkpoints_before_fresh_start_and_never_replays_or_downloads(tmp_path):
    chat = terminal_chat()
    selected = (SECOND, OTHER)
    snapshots = []

    def checkpoint(result):
        saved = restore(tmp_path, selected=selected)
        assert saved.manifest.completed == result.manifest.completed
        snapshots.append((chat.starts, saved.manifest.completed))

    result = run(chat, tmp_path, selected=selected, on_checkpoint=checkpoint)
    assert not result.error and snapshots == [(1, (SECOND,)), (2, selected)]
    first = result.folders[0]
    assert (first.received, first.filtered_groups, first.filtered, len(first.items)) == (35, 2, 18, 17)
    assert chat.actions == [
        "/start", (101, b"list-A"), (101, b"page-2"), (101, b"choice-2-1"),
        (101, b"show-data"), (128, b"next-data"),
        "/start", (201, b"list-A"), (201, b"page-2"), (201, b"choice-2-2"), (201, b"show-data"),
    ]
    assert len(list(tmp_path.iterdir())) == 1  # Only the traversal checkpoint.


@pytest.mark.parametrize("change", ["extra_line", "new_action", "duplicate", "url", "password",
                                    "in_place", "wrong_range", "missing_media"])
def test_uncertain_terminal_never_starts_next_folder(tmp_path, change):
    chat = terminal_chat()
    end = chat.script[4][-1]
    rows = end.reply_markup.rows
    if change == "extra_line":
        end.message += "\n其他状态"
    elif change == "new_action":
        rows[1].buttons.append(button("其他操作", b"other"))
    elif change == "duplicate":
        rows[2].buttons.append(button("资料目录", b"other-list"))
    elif change == "url":
        rows[2].buttons[0].type = tl.InlineButtonTypeUrl("https://example.invalid/")
    elif change == "password":
        rows[2].buttons[0].type.requires_password = True
    elif change == "in_place":
        end.id = 128
    elif change == "wrong_range":
        rows[0].buttons[0].text = "📍 26-35/35 定位"
    elif change == "missing_media":
        chat.script[4].pop(0)
    result = run(chat, tmp_path, selected=(SECOND, OTHER))
    assert result.error and chat.starts == 1 and chat.actions[-1] == (128, b"next-data")
    if change in ("wrong_range", "missing_media"):
        assert not result.folders and restore(tmp_path, selected=(SECOND, OTHER)) is None


@pytest.mark.parametrize("change", ["cancel", "edited", "edited_link", "preview",
                                    "message", "late_message", "catalog"])
def test_unknown_terminal_rechecks_before_next_selection_and_keeps_recoverable_prefix(tmp_path, change):
    chat = terminal_chat()
    selected = (SECOND, OTHER)
    stop = []

    def interrupt(_):
        if change == "cancel":
            stop.append(True)
        elif change == "edited":
            chat.rows[138].reply_markup.rows[2].buttons[0].type.data = b"changed"
        elif change == "edited_link":
            chat.rows[138].entities = [tl.MessageEntityTextUrl(2, 4, "https://example.invalid/")]
        elif change == "preview":
            chat.rows[138].media = tl.MessageMediaWebPage(tl.WebPageEmpty(1))
        elif change == "message":
            chat.rows[139] = msg(139, "人工操作", out=True)
        elif change == "catalog":
            chat.script[1] = [page(201, 2, 3, 2, [(1, SECOND.name, 35), (2, OTHER.name, 2)])]

    def progress(status):
        if change == "late_message" and status.startswith("文件夹 2/2 · 正在读取"):
            chat.rows[139] = msg(139, "人工操作", out=True)

    result = run(chat, tmp_path, selected=selected, on_checkpoint=interrupt, progress=progress,
                 cancelled=lambda: bool(stop))
    assert result.error and result.manifest.completed == (SECOND,)
    if change == "catalog":
        assert chat.starts == 2 and chat.actions[-1] == (201, b"page-2")
    else:
        assert chat.starts == 1 and chat.actions[-1] == (128, b"next-data")
    saved = restore(tmp_path, selected=selected)
    assert saved.manifest.completed == (SECOND,)
    resumed = Chat(OTHER, start=500)
    assert not run(resumed, tmp_path, selected=selected, completed=saved).error
    assert resumed.actions == ["/start", (501, b"list-A"), (501, b"page-2"),
                               (501, b"choice-2-2"), (501, b"show-data")]


@pytest.mark.parametrize("change", ["user", "bot", "message", "cancel"])
def test_intervening_change_prevents_next_command(tmp_path, change):
    chat = Chat(FIRST, SECOND)
    stop = []

    def interrupt(_):
        if change == "user":
            chat.me = ME + 1
        elif change == "bot":
            chat.user.id += 1
        elif change == "message":
            chat.rows[117] = msg(117, "人工操作", out=True)
        else:
            stop.append(True)

    result = run(chat, tmp_path, on_checkpoint=interrupt, cancelled=lambda: bool(stop))
    assert result.error and result.manifest.completed == (FIRST,) and chat.starts == 1


def test_restart_needs_exact_scope_explicit_action_and_fresh_validation(tmp_path):
    chat = Chat(FIRST, SECOND)
    chat.script[-1].pop(0)
    partial_result = run(chat, tmp_path)
    assert partial_result.failed == SECOND and partial_result.manifest.completed == (FIRST,)
    old = list(chat.actions)
    for mismatch in (dict(account_id="different"), dict(telegram_id=ME + 1),
                     dict(bot_username="@another_bot"), dict(catalog=replace(CATALOG, bot_id=BOT + 1)),
                     dict(keywords=("其他",)), dict(selected=(SECOND, FIRST)),
                     dict(catalog=replace(CATALOG, folders=(FIRST, SECOND, replace(OTHER, count=2))))):
        assert restore(tmp_path, **mismatch) is None
    saved = restore(tmp_path, generation=4)
    with pytest.raises(engine.BotError):
        run(chat, tmp_path, completed=partial_result, generation=4)
    assert chat.actions == old
    resumed = Chat(SECOND, start=500)
    result = run(resumed, tmp_path, completed=saved, generation=4)
    assert not result.error and result.manifest.completed == (FIRST, SECOND)
    assert resumed.starts == 1 and (501, b"choice-2-1") in resumed.actions
    stale = Chat()
    with pytest.raises(engine.BotError):
        run(stale, tmp_path, completed=saved, generation=4)
    assert not stale.actions


def test_checkpoint_corruption_causes_a_stop_not_an_automatic_retry(tmp_path):
    run(Chat(FIRST, SECOND), tmp_path)
    with closing(sqlite3.connect(next(tmp_path.glob("*.sqlite3")))) as db, db:
        db.execute("UPDATE traversal SET body='[]' WHERE position=0")
    with pytest.raises(engine.BotError, match="不可用"):
        restore(tmp_path)


def test_unwritable_checkpoint_stops_before_requesting_second_folder(tmp_path):
    bad = tmp_path / "file"
    bad.write_text("not a directory")
    chat = Chat(FIRST, SECOND)
    result = run(chat, bad)
    assert "保存失败" in result.error and chat.starts == 1
    assert not result.folders


def test_resume_after_interruption_cannot_replay_start_id_or_completed_folder(tmp_path):
    stopped = []
    first = run(Chat(FIRST, SECOND), tmp_path, on_checkpoint=stopped.append,
                cancelled=lambda: bool(stopped))
    stale = Chat(SECOND)
    second = run(stale, tmp_path, completed=first)
    assert "命令" in second.error and stale.actions == ["/start"]
    resumed = run(Chat(SECOND, start=500), tmp_path, completed=first)
    assert not resumed.error
    chat = Chat()
    with pytest.raises(engine.BotError, match="全部核实"):
        run(chat, tmp_path, completed=resumed)
    assert not chat.actions


def test_cancel_mid_second_folder_keeps_first_prefix_without_partial_items(tmp_path):
    chat = Chat(FIRST, SECOND)

    async def run_cancel():
        def cancel_after_batch(text):
            if "26/35" in text:
                asyncio.current_task().cancel()

        with pytest.raises(asyncio.CancelledError):
            await batch.scan_selected(chat, expected_bot_id=BOT, progress=cancel_after_batch,
                                      **options(tmp_path))

    asyncio.run(run_cancel())
    assert restore(tmp_path).manifest.completed == (FIRST,)
    assert (228, b"next-data") not in chat.actions


@pytest.mark.parametrize("operation", ["_save", "_restore"])
def test_cancel_does_not_release_a_scan_while_checkpoint_worker_is_running(tmp_path, monkeypatch, operation):
    completed = None
    if operation == "_restore":
        prefix = []
        completed = run(Chat(FIRST, SECOND), tmp_path, on_checkpoint=prefix.append,
                        cancelled=lambda: bool(prefix))
        assert completed.manifest.completed == (FIRST,)

    chat = Chat(FIRST, SECOND)
    entered, release, finished = threading.Event(), threading.Event(), threading.Event()
    original = getattr(batch, operation)

    def slow(*args):
        entered.set()
        assert release.wait(5)
        try:
            return original(*args)
        finally:
            finished.set()

    async def scenario():
        task = asyncio.create_task(batch.scan_selected(
            chat, expected_bot_id=BOT, completed=completed, **options(tmp_path)))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            task.cancel()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not task.done()  # Tk and the runtime must retain their ownership.
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert finished.is_set()

    with monkeypatch.context() as patch:
        patch.setattr(batch, operation, slow)
        asyncio.run(scenario())
    assert chat.starts == (1 if operation == "_save" else 0)
    assert restore(tmp_path).manifest.completed == (FIRST,)


def test_same_folder_duplicate_carries_its_own_album_proof_across_restart(tmp_path):
    chat = Chat(FIRST)
    chat.script[2][:2] = [
        video(102, group=99, media_id=555),
        video(103, "private-album-caption", group=99, media_id=555),
    ]
    live = run(chat, tmp_path, selected=(FIRST,))
    saved = restore(tmp_path, selected=(FIRST,), generation=4)
    expected = sha256(b"private-album-caption").hexdigest()
    for result in (live, saved):
        assert not result.error and result.manifest.received == 13
        assert len(result.manifest.items) == 12
        assert [i.message_id for i in result.manifest.items if i.media_id == 555] == [102]
        members = result.manifest.album_members
        assert members == result.folders[0].album_members
        assert [i.message_id for i in members] == [102, 103]
        assert members[1].caption_digest == expected
        assert members[1] not in result.manifest.items
    data = next(tmp_path.glob("*.sqlite3")).read_bytes()
    assert b"private-album-caption" not in data and b"sample-103.mp4" not in data


def test_later_album_rechecks_duplicate_from_an_earlier_folder_without_reselecting_it(tmp_path):
    chat = Chat(FIRST, SECOND)
    chat.script[6][:2] = [
        video(202, group=99, media_id=111),  # Same payload as earlier standalone #111.
        video(203, group=99, media_id=203),
    ]
    live = run(chat, tmp_path)
    saved = restore(tmp_path, generation=5)
    for result in (live, saved):
        manifest = result.manifest
        assert not result.error and manifest.received == 48 and manifest.filtered == 4
        assert len(manifest.items) == 43
        assert [i.message_id for i in manifest.items if i.media_id == 111] == [111]
        assert [i.message_id for i in manifest.items if i.grouped_id == 99] == [203]
        assert manifest.album_members == result.folders[1].album_members
        assert [(i.message_id, i.grouped_id, i.media_id) for i in manifest.album_members] == [
            (202, 99, 111), (203, 99, 203),
        ]  # No evidence or file entries for either sponsor album.
        assert all(i.folder == SECOND for i in manifest.album_members)


def test_excess_protected_album_reference_cannot_be_discarded_to_match_count(tmp_path):
    chat = Chat(FIRST)
    chat.script[2][0] = photo(102, group=99)
    chat.script[2][-2] = video(115, noforwards=True, group=99)
    result = run(chat, tmp_path, selected=(FIRST,))
    assert "自报不一致" in result.error and not result.folders
    assert restore(tmp_path, selected=(FIRST,)) is None


def test_reconciled_protected_album_is_only_counted_and_other_files_remain(tmp_path):
    chat = Chat(FIRST)
    chat.script[2][0] = photo(102, group=99)
    chat.script[2][1] = video(103, noforwards=True, group=99)
    live = run(chat, tmp_path, selected=(FIRST,))
    saved = restore(tmp_path, selected=(FIRST,))
    for result in (live, saved):
        manifest = result.manifest
        assert manifest.received == 13 and manifest.count_only == 2 and len(manifest.items) == 11
        assert not any(i.grouped_id == 99 for i in manifest.items + manifest.album_members)


@pytest.mark.parametrize("corruption", ["old-layout", "missing-sibling", "invalid-digest"])
def test_incomplete_or_obsolete_album_snapshot_never_becomes_downloadable(tmp_path, corruption):
    chat = Chat(FIRST)
    chat.script[2][:2] = [video(102, group=99, media_id=555), video(103, group=99, media_id=555)]
    live = run(chat, tmp_path, selected=(FIRST,))
    with closing(sqlite3.connect(next(tmp_path.glob("*.sqlite3")))) as db, db:
        payload = json.loads(db.execute("SELECT body FROM traversal").fetchone()[0])
        rows = payload[-1]
        if corruption == "old-layout":
            payload = [payload[1], payload[2], payload[3], [row[:5] for row in rows]]
        elif corruption == "missing-sibling":
            rows.pop(1)
        else:
            rows[1][-1] = "wrong"
        body = json.dumps(payload)
        digest = batch._digest([live.fingerprint, 0, body])
        db.execute("UPDATE traversal SET body=?, digest=?", (body, digest))
    with pytest.raises(engine.BotError, match="不可用"):
        restore(tmp_path, selected=(FIRST,))


class PartialNoticeChat(Chat):
    """The screenshot does not contain the toast; use a benign synthetic one."""

    async def __call__(self, request):
        self.answer = tl.messages.BotCallbackAnswer(
            0, message="内容正在投递" if request.data == b"show-data" else None,
        )
        return await super().__call__(request)


def test_unknown_toast_with_exact_26_plus_9_can_continue_once_and_checkpoint(tmp_path):
    chat = PartialNoticeChat(SECOND, OTHER)
    panel = chat.script[3][-1]
    panel.reply_markup.rows[0].buttons.insert(-1, button("☆ 标记", b"favorite"))
    # The first 26 already include a sponsor album; it must not end the folder.
    notes = []
    res = run(chat, tmp_path, selected=(SECOND, OTHER), progress=notes.append)
    assert not res.error and res.manifest.completed == (SECOND, OTHER)
    assert [part.received for part in res.folders] == [35, 1]
    assert len(res.folders[0].items) == 31 and res.folders[0].filtered == 4
    assert any("26/35" in s for s in notes)
    assert [x for x in chat.actions if x in {
        (128, b"next-data"), (128, b"jump"), (128, b"favorite"), (128, b"list-C")
    }] == [(128, b"next-data")]
    assert chat.starts == 2


@pytest.mark.parametrize("failure", ["missing_jump", "range", "count", "password", "url",
                                     "duplicate", "new_action", "extra_panel_text", "in_place",
                                     "interleaved"])
def test_unknown_toast_stops_if_partial_proof_is_not_exact(tmp_path, failure):
    chat = PartialNoticeChat(SECOND, OTHER)
    panel = chat.script[3][-1]
    rows = panel.reply_markup.rows
    if failure == "missing_jump":
        rows[0].buttons.pop(1)
    elif failure == "range":
        rows[0].buttons[1].text = "📍 2-26/35 定位"
    elif failure == "count":
        chat.script[3].pop(0)
    elif failure == "password":
        rows[0].buttons[0].type.requires_password = True
    elif failure == "url":
        rows[0].buttons[0].type = tl.InlineButtonTypeUrl("https://example.invalid/")
    elif failure == "duplicate":
        rows[0].buttons.append(button("读取下一组", b"alt-data"))
    elif failure == "new_action":
        rows[0].buttons.append(button("其他操作", b"unexpected"))
    elif failure == "extra_panel_text":
        panel.message += "\n附加未知状态"
    elif failure == "in_place":
        panel.id = 101

    calls = []
    def progress(value):
        calls.append(value)
        if failure == "interleaved" and "已发送：26/35" in value:
            # The panel is no longer the latest successful action.
            chat.rows[129] = msg(129, "有人在聊天中操作", out=True)

    result = run(chat, tmp_path, selected=(SECOND, OTHER), progress=progress)
    assert result.error and not result.manifest.completed
    assert chat.starts == 1 and chat.actions[-1] == (101, b"show-data")
    if failure == "interleaved":
        assert "聊天内容已变化" in result.error
        assert result.partial_received == 26


def test_single_folder_keeps_existing_stop_on_unknown_intermediate_toast():
    chat = PartialNoticeChat(SECOND)
    with pytest.raises(engine.BotError, match="未点击下一组"):
        asyncio.run(engine.scan_folders(chat, HANDLE, (SECOND,), plugin=DEMO, expected_bot_id=BOT))
    assert chat.actions[-1] == (101, b"show-data")


def test_v2_checkpoint_with_optional_dates_reads_old_rows_without_guessing(tmp_path):
    live = run(Chat(FIRST), tmp_path, selected=(FIRST,))
    recovered = restore(tmp_path, selected=(FIRST,))
    assert [(i.message_day, i.media_suffix) for i in recovered.manifest.items] == [
        (i.message_day, i.media_suffix) for i in live.manifest.items
    ]
    assert all(i.message_day for i in recovered.manifest.items)
    with closing(sqlite3.connect(next(tmp_path.glob("*.sqlite3")))) as db, db:
        record = json.loads(db.execute("SELECT body FROM traversal WHERE position=0").fetchone()[0])
        for row in record[5]:
            assert len(row) == 7 and isinstance(row.pop(), dict)
        body = json.dumps(record, separators=(",", ":"))
        db.execute("UPDATE traversal SET body=?, digest=?", (body, batch._digest([live.fingerprint, 0, body])))
    legacy = restore(tmp_path, selected=(FIRST,))
    assert [i.media_id for i in legacy.manifest.items] == [i.media_id for i in live.manifest.items]
    assert all(i.message_day == "" and i.media_suffix == "" for i in legacy.manifest.items)


def test_real_unpinned_v2_scope_prompts_without_replay_then_manual_rescan(tmp_path):
    """Reproduce the old path/schema/hashes independently, not by editing a new row."""
    def encode(data):
        return json.dumps(data, separators=(",", ":"))

    def digest(data):
        return sha256(encode(data).encode()).hexdigest()

    owner = digest(["local-account", ME, BOT])
    path = tmp_path / f"traversal-{owner}.sqlite3"
    scope = digest([2, owner, HANDLE.casefold(), ["赞助"],
                    [[f.page, f.number, f.name, f.count] for f in CATALOG.folders],
                    [[f.page, f.number] for f in (FIRST, SECOND)]])
    rows = [[55 + i, None, 4, "video", 1401 + i, sha256(b"").hexdigest()] for i in range(FIRST.count)]
    body = encode([2, 101, 0, 0, 0, rows])
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE traversal(
            scope TEXT, position INTEGER, high INTEGER, body TEXT, digest TEXT,
            PRIMARY KEY(scope, position))""")
        db.execute("INSERT INTO traversal VALUES(?,?,?,?,?)", (scope, 0, 101, body, digest([scope, 0, body])))
    evidence = path.read_bytes()
    legacy = plugin(plugin_id="miaomiao")
    assert restore(tmp_path) is None  # Other plugin, same bot.
    assert restore(tmp_path, plugin=legacy, telegram_id=ME+1) is None
    assert restore(tmp_path, plugin=legacy, selected=(SECOND,)) is None
    with pytest.raises(batch.BotError, match="旧版扫描断点.*扫描所选"):
        restore(tmp_path, plugin=legacy)
    assert list(tmp_path.iterdir()) == [path] and path.read_bytes() == evidence
    chat = Chat(FIRST, SECOND)
    fresh = run(chat, tmp_path, plugin=legacy)
    assert not fresh.error and chat.starts == 2 and fresh.manifest.items[0].message_id == 102
    restored = restore(tmp_path, plugin=legacy)
    assert restored.plugin_pin == legacy.pin and restored.fingerprint == fresh.fingerprint
    assert path.read_bytes() == evidence
