"""Offline Bot page jobs: catalog, per-folder scan results, re-filtering and queue handoff.

Every Bot, panel and item is synthetic. No real account, chat or media.
"""
import asyncio
import concurrent.futures
import json
from dataclasses import replace
import threading
from types import SimpleNamespace

import pytest

from tests.bot_fixtures import DEMO
from tests.test_bot_scan import BOT, HANDLE, Client, detail, msg, page, partial, photo, terminal, video, welcome
from tgdl import bot_session, bot_scan as engine
from tgdl.bot_state import BotState, FolderResult, combine, folder_status

ME = 222
ACCOUNT = "default"
FIRST = engine.Folder(1, "首个目录", 13, 1)
SECOND = engine.Folder(1, "第二页目录", 35, 2)
OTHER = engine.Folder(2, "未选目录", 1, 2)
CATALOG = engine.Catalog(BOT, (FIRST, SECOND, OTHER))


@pytest.fixture(autouse=True)
def fast_poll(monkeypatch, tmp_path):
    monkeypatch.setattr(engine, "_POLL_SECONDS", 0)
    monkeypatch.setattr(engine, "_REPLY_TIMEOUT", 1)
    monkeypatch.setattr(bot_session, "data_dir", lambda: tmp_path)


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

    async def get_messages(self, bot, *, min_id=0, ids=None, limit=None):
        if isinstance(ids, list):
            return [self.rows.get(mid) for mid in ids]
        return await super().get_messages(bot, min_id=min_id, ids=ids, limit=limit)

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


class App:
    """Just the application surface the Bot jobs use."""

    def __init__(self, chat):
        self.client = chat
        self._extra_runtimes = {}
        self._bot_job_button = object()
        self.logs, self.accepted = [], []
        self.job = None

    def _selected_view_account(self):
        return ACCOUNT

    def _manual_account_blocked(self, account):
        return False

    def _pin_manual_action(self, account):
        self.job = SimpleNamespace(
            account=account, client=self.client, runtime=None, stop=threading.Event(),
            interrupted=threading.Event(), current=lambda app, **_: True,
            settings=SimpleNamespace(download_dir=self.output))
        return self.job

    def _submit_manual(self, job, button, work, *, transfer=False, return_result=False):
        future = concurrent.futures.Future()
        try:
            future.set_result(asyncio.run(work(job.client, job.settings)))
        except BaseException as exc:  # noqa: BLE001 - mirrors the runner's future
            future.set_exception(exc)
        return future

    def _log_account(self, account, text):
        self.logs.append(text)

    def _accept_download_batch(self, job, source, display, count, validate, prepare):
        validate()
        payload, hints = asyncio.run(prepare(job.client))
        self.accepted.append((source, display, count, payload, hints))
        return "accepted"


def context(**changes):
    return bot_session.BotContext(ACCOUNT, DEMO, HANDLE, ("赞助",), "示例 Bot") if not changes else replace(
        bot_session.BotContext(ACCOUNT, DEMO, HANDLE, ("赞助",), "示例 Bot"), **changes)


def scan(chat, folders, *, ctx=None, catalog=CATALOG, cancel=None):
    app = App(chat)
    seen, status = [], []
    outcome = bot_session.scan(
        app, ctx or context(), user=ME, catalog=catalog, folders=folders,
        status=lambda folder, text: status.append((folder.name, text)), cancel=cancel or threading.Event(),
        on_folder=seen.append).result()
    return outcome, seen, status, app


def state(tmp_path):
    return BotState(tmp_path, ACCOUNT, BOT)


def test_catalog_is_saved_with_names_so_it_shows_without_contacting_the_bot(tmp_path):
    chat = Chat()
    chat.script = [[page(11, 1, 3, 2, [(1, FIRST.name, 13)])], [page(11, 2, 3, 2, [(1, SECOND.name, 35),
                                                                                     (2, OTHER.name, 1)])]]
    chat.send_message = Client.send_message.__get__(chat)
    app = App(chat)
    user, catalog, read_at = bot_session.read_catalog(
        app, context(), status=lambda text: None, cancel=threading.Event()).result()
    assert user == ME and catalog.folders == CATALOG.folders and read_at
    saved_user, saved, saved_at, results = state(tmp_path).load()
    assert (saved_user, saved.folders, saved_at, results) == (ME, CATALOG.folders, read_at, {})


def test_each_folder_is_saved_on_its_own_and_combined_for_download(tmp_path):
    chat = Chat(FIRST, SECOND)
    outcome, seen, status, app = scan(chat, (FIRST, SECOND))
    assert outcome == bot_session.ScanOutcome(2)
    assert [r.folder for r in seen] == [FIRST, SECOND] and all(r.done for r in seen)
    assert [len(r.manifest.items) for r in seen] == [13, 31]
    assert [r.manifest.filtered for r in seen] == [0, 4]
    assert chat.actions == [
        "/start", (101, b"list-A"), (101, b"choice-1-1"), (101, b"show-data"),
        "/start", (201, b"list-A"), (201, b"page-2"), (201, b"choice-2-1"),
        (201, b"show-data"), (228, b"next-data"),
    ]
    assert status[0][0] == FIRST.name and any("35/35" in text for _, text in status)
    _, _, _, results = state(tmp_path).load()
    assert {r.folder for r in results.values()} == {FIRST, SECOND}
    merged = combine(results.values())
    assert merged.received == 48 and len(merged.items) == 44
    raw = state(tmp_path).path.read_bytes()
    # Folder names, IDs and the user's own keywords only; never captions or callbacks.
    for secret in ("赞助 https", HANDLE, "sample-", "private", "show-data"):
        assert secret.encode() not in raw
    assert all("首个目录" not in line for line in app.logs)


def test_a_stopped_folder_ends_the_run_but_keeps_earlier_folders(tmp_path):
    chat = Chat(FIRST, SECOND)
    chat.script[-3] = [detail(201, "不同的目录", SECOND.count)]
    outcome, seen, _, _ = scan(chat, (FIRST, SECOND, OTHER))
    assert outcome.finished == 1 and outcome.stopped == SECOND and outcome.error
    _, _, _, results = state(tmp_path).load()
    assert results["首个目录"].done
    assert results["第二页目录"].status == "stopped" and "非预期菜单" in results["第二页目录"].reason
    assert "未选目录" not in results
    assert folder_status(SECOND, results["第二页目录"]) == ("⚠ 已停", "warn")
    # Scanning only the stopped folder again replaces its failure.
    outcome, _, _, _ = scan(Chat(SECOND, start=500), (SECOND,))
    assert outcome.finished == 1 and state(tmp_path).load()[3]["第二页目录"].done


def test_a_failed_rescan_keeps_the_previous_files_available(tmp_path):
    scan(Chat(OTHER), (OTHER,))
    chat = Chat(OTHER, start=500)
    chat.script[-1] = [video(502), video(503), terminal(504, 1)]
    outcome, _, _, _ = scan(chat, (OTHER,))
    assert outcome.stopped == OTHER
    result = state(tmp_path).load()[3]["未选目录"]
    assert result.done and result.reason and len(result.manifest.items) == 1
    assert folder_status(OTHER, result) == ("⚠ 已停", "warn")


def test_cancel_never_marks_a_folder_as_stopped(tmp_path):
    cancel = threading.Event()
    chat = Chat(FIRST, SECOND)
    original = chat.get_messages

    async def cancel_on_second(*args, **kwargs):
        if chat.starts == 2:
            cancel.set()
        return await original(*args, **kwargs)

    chat.get_messages = cancel_on_second
    outcome, seen, _, _ = scan(chat, (FIRST, SECOND), cancel=cancel)
    assert outcome.cancelled and outcome.finished == 1 and [r.folder for r in seen] == [FIRST]
    assert set(state(tmp_path).load()[3]) == {"首个目录"}


def test_duplicate_or_stale_folders_are_rejected_before_sending(tmp_path):
    twins = engine.Catalog(BOT, (FIRST, replace(FIRST, number=2)))
    hollow = replace(OTHER, count=0)
    for catalog, folders in ((twins, (FIRST,)), (CATALOG, (replace(FIRST, count=12),)), (CATALOG, ()),
                             (engine.Catalog(BOT, (FIRST, SECOND, hollow)), (hollow,))):
        chat = Chat()
        with pytest.raises(bot_session.TGDLInputError):
            scan(chat, folders, catalog=catalog)
        assert not chat.actions


def test_another_login_is_not_mixed_into_saved_results(tmp_path):
    scan(Chat(OTHER), (OTHER,))
    store = state(tmp_path)
    store.save_catalog(ME + 1, CATALOG, "2026-12-17 10:00")
    user, _, _, results = store.load()
    assert user == ME + 1 and results == {}
    chat = Chat(OTHER)
    chat.me = ME + 1
    with pytest.raises(bot_session.TGDLInputError, match="不是读取目录时"):
        scan(chat, (OTHER,))
    assert not chat.actions


def test_new_count_shows_an_update_and_downloaded_files_are_recognised(tmp_path):
    scan(Chat(OTHER), (OTHER,))
    result = state(tmp_path).load()[3]["未选目录"]
    assert folder_status(OTHER, result) == ("✓ 1 个附件", "ok")
    assert folder_status(replace(OTHER, count=5), result) == ("有更新 +4", "accent")
    media = {(i.kind, i.media_id) for i in result.manifest.items}
    assert folder_status(OTHER, result, media) == ("已全部下载", "ok")
    assert folder_status(SECOND, None) == ("未扫描", "muted")


def test_refilter_applies_new_keywords_by_message_id_without_any_click(tmp_path):
    chat = Chat(FIRST)
    scan(chat, (FIRST,))
    old = state(tmp_path).load()[3]["首个目录"]
    clicks = len(chat.actions)
    chat.rows[105] = photo(105, "新广告词")
    app = App(chat)
    outcome = bot_session.refilter(app, context(keywords=("新广告词",)), user=ME, results=(old,),
                                   status=lambda *_: None, cancel=threading.Event(),
                                   on_folder=lambda _: None).result()
    assert outcome.finished == 1 and len(chat.actions) == clicks
    new = state(tmp_path).load()[3]["首个目录"]
    assert new.keywords == ("新广告词",) and len(new.manifest.items) == 12 and new.manifest.filtered == 1
    del chat.rows[105]
    outcome = bot_session.refilter(app, context(), user=ME, results=(new,), status=lambda *_: None,
                                   cancel=threading.Event(), on_folder=lambda _: None).result()
    assert outcome.stopped == FIRST and "重新扫描" in outcome.error


@pytest.mark.parametrize("earlier_build", [False, True])
def test_refiltering_after_a_stopped_rescan_keeps_the_list_marked_as_earlier(tmp_path, earlier_build):
    chat = Chat(FIRST)
    scan(chat, (FIRST,))
    state(tmp_path).save_folder(ME, FolderResult(FIRST, "stopped", "2026-12-18 10:00", "菜单对不上"))
    path = state(tmp_path).path
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert raw["bots"][str(BOT)]["folders"]["首个目录"]["outdated"] is True
    if earlier_build:  # As saved before the flag existed: a reason alone must still count.
        del raw["bots"][str(BOT)]["folders"]["首个目录"]["outdated"]
        path.write_text(json.dumps(raw), encoding="utf-8")
    old = state(tmp_path).load()[3]["首个目录"]
    assert old.done and old.reason and old.outdated
    outcome = bot_session.refilter(App(chat), context(keywords=("新广告词",)), user=ME, results=(old,),
                                   status=lambda *_: None, cancel=threading.Event(),
                                   on_folder=lambda _: None).result()
    assert outcome.finished == 1
    new = state(tmp_path).load()[3]["首个目录"]
    # New keywords applied, but re-reading old messages is not a rescan: still the earlier list.
    assert new.keywords == ("新广告词",) and not new.reason and new.outdated
    assert folder_status(FIRST, new) == ("有变化，需重扫", "accent")


def test_a_refilter_that_failed_once_and_then_succeeds_is_current_again(tmp_path):
    chat = Chat(FIRST)
    scan(chat, (FIRST,))

    def refilter(result):
        return bot_session.refilter(App(chat), context(keywords=("新广告词",)), user=ME, results=(result,),
                                    status=lambda *_: None, cancel=threading.Event(),
                                    on_folder=lambda _: None).result()

    kept = chat.rows.pop(105)  # A passing hiccup: one message cannot be read back this time.
    assert refilter(state(tmp_path).load()[3]["首个目录"]).stopped == FIRST
    failed = state(tmp_path).load()[3]["首个目录"]
    assert failed.done and failed.reason and not failed.outdated
    assert folder_status(FIRST, failed) == ("⚠ 已停", "warn")
    chat.rows[105] = kept
    assert refilter(failed).finished == 1
    new = state(tmp_path).load()[3]["首个目录"]
    assert not new.reason and not new.outdated and new.keywords == ("新广告词",)
    assert folder_status(FIRST, new)[1] == "ok"


def test_a_list_that_already_disagreed_in_an_earlier_build_still_marks_the_result(tmp_path):
    scan(Chat(OTHER), (OTHER,))
    store = state(tmp_path)
    store.save_catalog(ME, engine.Catalog(BOT, (FIRST, SECOND, replace(OTHER, count=0))), "2026-12-18 10:00")
    raw = json.loads(store.path.read_text(encoding="utf-8"))
    del raw["bots"][str(BOT)]["folders"]["未选目录"]["outdated"]  # As an earlier build left it.
    store.path.write_text(json.dumps(raw), encoding="utf-8")
    assert not store.load()[3]["未选目录"].outdated
    store.save_catalog(ME, CATALOG, "2026-12-18 11:00")  # The old count again.
    assert store.load()[3]["未选目录"].outdated


def test_enqueue_freezes_the_rules_save_path_for_each_file(tmp_path):
    scan(Chat(OTHER), (OTHER,))
    result = state(tmp_path).load()[3]["未选目录"]
    app = App(Chat())
    app.output = tmp_path / "downloads"
    manifest = combine([result])
    assert bot_session.enqueue(app, context(), user=ME, manifest=manifest, items=manifest.items) == "accepted"
    source, display, count, payload, hints = app.accepted[0]
    item = manifest.items[0]
    assert (source, display, count) == ("bot", "示例 Bot", 1)
    assert payload["paths"] == [["Bot", "示例 Bot", "未选目录", f"{item.message_day}_{item.media_id}"]]
    assert hints[0][1] == f"{item.message_day}_{item.media_id}"


App.output = None
