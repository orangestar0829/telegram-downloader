"""The Bot page with a real Tk root and synthetic saved state. No Telegram, no user data."""
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.bot_fixtures import DEMO
from tests.test_gui_smoke import tk_window  # noqa: F401 - fixture
from tgdl import bot_page, bot_session
from tgdl.bot_state import BotState, FolderResult
from tgdl.bot_store import BotSettings, BotStore
from tgdl.bot_scan import Catalog, Folder, Item, Manifest

CITY, SEA, PETS = Folder(1, "城市夜景", 3, 1), Folder(2, "海边旅行", 2, 1), Folder(3, "宠物日常", 4, 1)
CATALOG = Catalog(777, (CITY, SEA, PETS))


def item(folder, mid, kind="photo", size=2048, suffix=".jpg", archive=""):
    return Item(folder, mid, None, size, kind, "", 9000 + mid, "0" * 64, archive, "20261210", suffix or archive)


def row(page, folder):
    """Status column of one folder row; rows are keyed by page and number, not by name."""
    return page.folders.item(f"{folder.page}:{folder.number}", "values")[1]


def done(folder, *items, keywords=("赞助", "广告"), filtered=0):
    return FolderResult(folder, "done", "2026-12-17 14:02", "", Manifest(777, items, filtered, (folder,), folder.count),
                        tuple(i.message_id for i in items), keywords)


@pytest.fixture
def setup(tmp_path, monkeypatch, tk_window):
    tk, root = tk_window
    root.geometry("1100x620")
    for module in (bot_page, bot_session):
        monkeypatch.setattr(module, "data_dir", lambda: tmp_path)
    monkeypatch.setattr("tgdl.bot_queue.data_dir", lambda: tmp_path)
    app = SimpleNamespace(settings=SimpleNamespace(download_dir=tmp_path / "dl"), _closing=False,
                          _interrupt_bot_job=Mock())

    def make(account="default"):
        page = bot_page.BotPage(root, app, account)
        page.pack(fill="both", expand=True)
        root.update()
        return page

    return SimpleNamespace(tk=tk, root=root, app=app, make=make, path=tmp_path)


def saved(tmp, *results, account="default"):
    BotStore(tmp).install(DEMO)
    state = BotState(tmp, account, 777)
    state.save_catalog(321, CATALOG, "2026-12-17 14:02")
    for result in results:
        state.save_folder(321, result)


def test_empty_states_guide_to_import_then_reading_the_folder_list(setup):
    page = setup.make()
    assert page.empty_title.cget("text") == "先导入 Bot 规则文件" and not page.main.winfo_ismapped()
    assert not page.primary.winfo_ismapped()
    BotStore(setup.path).install(DEMO)
    page.reload()
    setup.root.update()
    assert page.empty_title.cget("text") == "读取 Bot 目录" and page.empty_primary.cget("text") == "读取目录"
    assert page.title.cget("text") == "示例" and "@trial_fixture_bot" in page.subtitle.cget("text")


def test_saved_folders_show_status_and_attachments_of_ticked_folders(setup):
    city = (item(CITY, 1), item(CITY, 2, "video", 50 * 2**20, ".mp4"), item(CITY, 3, "archive", 4096, "", ".zip"))
    saved(setup.path, done(CITY, *city, filtered=1),
          FolderResult(PETS, "stopped", "2026-12-17 14:05", "第 3 组菜单对不上"))
    page = setup.make()
    rows = {f.name: row(page, f) for f in CATALOG.folders}
    assert rows == {"城市夜景": "✓ 3 个附件", "海边旅行": "未扫描", "宠物日常": "⚠ 已停"}
    assert page.secondary.cget("text") == "扫描" and str(page.secondary.cget("state")) == "disabled"
    page._tick_folders(True)
    setup.root.update()
    assert page.items.get_children() == ("photo:9001", "video:9002", "archive:9003")
    assert page.items.item("archive:9003", "values")[4] == "需手动勾"
    assert page.items.item("photo:9001", "values")[2] == "20261210_9001.jpg"
    assert "过滤广告 1" in page.item_count.cget("text")
    assert page.primary.cget("text").startswith("下载 2 个 · ")
    assert page.secondary.cget("text") == "扫描 2 个"
    assert page.banner.winfo_ismapped() and "宠物日常" in page.banner_text.cget("text")
    assert "城市夜景已扫描" in page.info.cget("text") and "宠物日常已停" in page.info.cget("text")
    # Clicking a row toggles it; the main button follows.
    page.items.update()
    box = page.items.bbox("photo:9001")
    page._click_item(SimpleNamespace(y=box[1] + 2))
    assert page.primary.cget("text").startswith("下载 1 个")


def test_downloaded_files_are_hidden_and_never_offered_again(setup, monkeypatch):
    city = (item(CITY, 1), item(CITY, 2))
    saved(setup.path, done(CITY, *city))
    monkeypatch.setattr("tgdl.bot_queue.downloaded_media", lambda *_: frozenset({("photo", 9001)}))
    page = setup.make()
    page._tick_folders(True)
    assert page.items.get_children() == ("photo:9002",) and "隐藏已下载 1" in page.item_count.cget("text")
    page.hide_done.set(False)
    page.render()
    assert page.items.item("photo:9001", "values")[4] == "已下载"
    assert page.primary.cget("text").startswith("下载 1 个")
    monkeypatch.setattr("tgdl.bot_queue.downloaded_media", lambda *_: frozenset({("photo", 9001), ("photo", 9002)}))
    page._refresh_marks()
    page.render()
    assert row(page, CITY) == "已全部下载"


def test_changed_keywords_ask_to_refilter_before_any_download(setup, monkeypatch):
    saved(setup.path, done(CITY, item(CITY, 1), keywords=("旧词",)))
    page = setup.make()
    page._tick_folders(True)
    assert page.primary.cget("text") == "重新过滤 1 个文件夹"
    calls = []
    monkeypatch.setattr(bot_session, "refilter", lambda app, ctx, **kw: calls.append((ctx, kw)) or Future())
    page.primary.invoke()
    assert calls and calls[0][0].keywords == ("赞助", "广告") and page.busy
    page.cancel()
    assert page.job[2].is_set()


def test_one_click_download_hands_selected_files_to_the_queue(setup, monkeypatch):
    saved(setup.path, done(CITY, item(CITY, 1), item(CITY, 2)))
    page = setup.make()
    page._tick_folders(True)
    handed = []
    monkeypatch.setattr(bot_session, "enqueue", lambda app, ctx, **kw: handed.append((ctx, kw)))
    page.primary.invoke()
    (ctx, options), = handed
    assert ctx.bot_name == "示例" and options["user"] == 321
    assert [i.message_id for i in options["items"]] == [1, 2]
    assert page.items.item("photo:9001", "values")[4] == "排队中"
    assert str(page.primary.cget("state")) == "disabled" and "下载队列" in page.info.cget("text")


def test_scan_shows_live_progress_and_saves_each_folder(setup, monkeypatch):
    saved(setup.path)
    page = setup.make()
    page._tick_folders(True)
    future = Future()
    launched = {}

    def scan(app, ctx, *, user, catalog, folders, status, cancel, on_folder):
        launched.update(folders=folders, status=status, on_folder=on_folder)
        return future

    monkeypatch.setattr(bot_session, "scan", scan)
    page.secondary.invoke()
    assert [f.name for f in launched["folders"]] == ["城市夜景", "海边旅行", "宠物日常"]
    assert page.secondary.cget("text") == "停止" and page.progress.winfo_manager()
    launched["status"](CITY, "Bot 已发送：2/3 条")
    page._poll()
    assert row(page, CITY) == "扫描中 2/3"
    assert row(page, SEA) == "排队中"
    result = done(CITY, item(CITY, 1))
    BotState(setup.path, "default", 777).save_folder(321, result)
    launched["on_folder"](result)
    page._poll()
    assert row(page, CITY) == "✓ 1 个附件"
    assert page.primary.cget("text").startswith("下载 1 个")  # Finished folders can download meanwhile.
    future.set_result(bot_session.ScanOutcome(1, SEA, "菜单对不上"))
    page._poll()
    assert not page.busy and "「海边旅行」停下了" in page.info.cget("text")


def test_switching_account_shows_that_accounts_own_state(setup):
    saved(setup.path, done(CITY, item(CITY, 1)))
    page = setup.make()
    page._tick_folders(True)
    page.set_account("other")
    setup.root.update()
    assert page.account == "other" and not page.checked and page.empty_title.cget("text") == "读取 Bot 目录"
    page.set_account("default")
    assert page.folders.get_children() == ("1:1", "1:2", "1:3")


def test_settings_dialog_saves_shared_username_keywords_and_display_name(setup):
    saved(setup.path)
    page = setup.make()
    page.open_settings()
    setup.root.update()
    dialog = next(w for w in setup.root.winfo_children()
                  if isinstance(w, setup.tk.Toplevel) and w.title() == "Bot 设置")
    entries = [w for w in _descendants(dialog) if w.winfo_class() == "TEntry"]
    values = [entry.get() for entry in entries]
    assert values == ["@trial_fixture_bot", "赞助, 广告", "示例"]
    for entry, text in zip(entries, ("@renamed_bot", "推广，赞助", "我的 Bot")):
        entry.delete(0, "end")
        entry.insert(0, text)
    save = next(w for w in _descendants(dialog) if w.winfo_class() == "TButton" and w.cget("text") == "保存")
    save.invoke()
    setup.root.update()
    assert not dialog.winfo_exists()
    assert BotStore(setup.path).settings(777) == BotSettings("@renamed_bot", ("推广", "赞助"), "我的 Bot")
    assert page.title.cget("text") == "我的 Bot" and "Bot\\我的 Bot\\<文件夹名>\\" in page.path_hint.cget("text")


def _descendants(widget):
    found = list(widget.winfo_children())
    for child in list(found):
        found.extend(_descendants(child))
    return found


def test_failed_handoff_puts_the_files_back_and_says_why(setup, monkeypatch):
    saved(setup.path, done(CITY, item(CITY, 1)))
    page = setup.make()
    page._tick_folders(True)
    future = Future()
    monkeypatch.setattr(bot_session, "enqueue", lambda *a, **k: future)
    page.primary.invoke()
    assert page.items.item("photo:9001", "values")[4] == "排队中"
    future.set_exception(bot_session.LoginChanged())
    page._watch_handoff(future, {("photo", 9001)})
    assert page.items.item("photo:9001", "values")[4] == "" and "没能加入下载队列" in page.info.cget("text")


def _real_queue(setup, monkeypatch):
    """Hand files to an actual ManualQueue, as TGD does, and return what was accepted."""
    from tgdl import bot_queue
    from tgdl.manual_queue import ManualQueue

    queue = setup.app._manual_queue = ManualQueue(setup.path / "manual-downloads.sqlite3")
    accepted = []

    def enqueue(app, ctx, *, user, manifest, items):
        ticket = bot_queue.prepare_download(manifest, items, account_id="default", user_id=user,
                                            bot_username=ctx.username, keywords=ctx.keywords,
                                            output_dir=setup.path / "dl")
        accepted.append(queue.accept(bot_queue.SOURCE_KEY, "default", ctx.bot_name, bot_queue.pack_ticket(ticket),
                                     len(items), hints=bot_queue.naming_hints(ticket)))
        future = Future()
        future.set_result(accepted[-1])
        return future

    monkeypatch.setattr(bot_session, "enqueue", enqueue)
    return queue, accepted


def test_queued_cancelled_then_ticked_again_from_the_persistent_queue(setup, monkeypatch):
    saved(setup.path, done(CITY, item(CITY, 1), item(CITY, 2)))
    queue, accepted = _real_queue(setup, monkeypatch)
    page = setup.make()
    page._tick_folders(True)
    page.primary.invoke()
    assert not page.handing_off and page.pending == {("photo", 9001), ("photo", 9002)}
    assert [page.items.item(row, "values")[4] for row in page.items.get_children()] == ["排队中", "排队中"]
    assert str(page.primary.cget("state")) == "disabled"
    queue.cancel(accepted[0].key, "default")  # 「下载待办」→「取消剩余」
    page._refresh_marks()
    page.render()
    assert [page.items.item(row, "values")[4] for row in page.items.get_children()] == ["", ""]
    assert page.primary.cget("text").startswith("下载 2 个")


def test_waiting_files_are_still_recognised_after_a_restart(setup, monkeypatch):
    saved(setup.path, done(CITY, item(CITY, 1), item(CITY, 2)))
    queue, accepted = _real_queue(setup, monkeypatch)
    first = setup.make()
    first._tick_folders(True)
    first.excluded.add(("photo", 9002))
    first.primary.invoke()
    first.destroy()
    restarted = setup.make()  # A new page with no memory of the click.
    restarted._tick_folders(True)
    assert restarted.items.item("photo:9001", "values")[4] == "排队中"
    assert restarted.items.item("photo:9002", "values")[4] == ""
    assert restarted.primary.cget("text").startswith("下载 1 个")


def test_failed_old_plugin_conversion_is_shown_and_can_be_retried(setup):
    from tests.test_bot_rules import _enable, _install_old

    folder, pin = _install_old(setup.path)
    original = (folder / "rules.json").read_bytes()
    (folder / "rules.json").write_bytes(original + b" ")
    _enable(setup.path, "default", pin)
    page = setup.make()
    assert page.empty_title.cget("text") == "旧插件没能自动转换"
    assert "摘要不一致" in page.empty_text.cget("text") and page.empty_secondary.cget("text") == "重试"
    (folder / "rules.json").write_bytes(original)
    page.empty_secondary.invoke()
    setup.root.update()
    assert page.rules is not None and page.empty_title.cget("text") == "读取 Bot 目录"


def test_updated_or_stopped_folders_offer_only_their_last_verified_files_and_say_so(setup):
    saved(setup.path, done(CITY, item(CITY, 1)), done(SEA, item(SEA, 11)))
    state = BotState(setup.path, "default", 777)
    state.save_catalog(321, Catalog(777, (Folder(1, "城市夜景", 5, 1), SEA, PETS)), "2026-12-17 15:00")
    page = setup.make()
    assert row(page, CITY) == "有更新 +2"
    page.checked = {"城市夜景"}
    page.render()
    assert page.items.item("photo:9001", "values")[4] == "上次核实"
    assert "含上次核实的结果" in page.item_count.cget("text")
    assert page.primary.cget("text").startswith("下载上次已核实的 1 项 · ")
    page.checked = {"城市夜景", "海边旅行"}
    page.render()
    assert page.items.item("photo:9011", "values")[4] == ""
    assert page.primary.cget("text").startswith("下载 2 个（含上次已核实 1 项）")
    # A rescan that stops keeps the earlier files, labelled the same way.
    state.save_folder(321, FolderResult(SEA, "stopped", "2026-12-17 15:05", "菜单对不上"))
    page._load_state()
    page.checked = {"海边旅行"}
    page.render()
    assert row(page, SEA) == "⚠ 已停"
    assert page.items.item("photo:9011", "values")[4] == "上次核实"
    assert page.primary.cget("text").startswith("下载上次已核实的 1 项")



def test_an_empty_folder_keeps_the_whole_list_and_is_never_sent_to_scan(setup, monkeypatch):
    hollow = Folder(4, "空相册", 0, 1)
    saved(setup.path, done(CITY, item(CITY, 1)))
    BotState(setup.path, "default", 777).save_catalog(321, Catalog(777, (CITY, SEA, PETS, hollow)), "2026-12-17 15:00")
    page = setup.make()
    assert page.catalog is not None and len(page.catalog.folders) == 4 and page.main.winfo_ismapped()
    assert row(page, hollow) == "空" and row(page, CITY) == "✓ 1 个附件" and row(page, SEA) == "未扫描"
    page._tick_folders(True)
    assert page.secondary.cget("text") == "扫描 2 个" and "空相册是空的" in page.info.cget("text")
    launched = []
    monkeypatch.setattr(bot_session, "scan", lambda app, ctx, **kw: launched.append(kw["folders"]) or Future())
    page.secondary.invoke()
    assert launched == [(SEA, PETS)]
    page.cancel()


def test_same_named_folders_keep_the_page_working_and_only_they_are_locked(setup):
    twin = Folder(4, "城市夜景", 6, 1)
    saved(setup.path, done(CITY, item(CITY, 1)))
    page = setup.make()
    page._tick_folders(True)
    assert page.items.get_children() == ("photo:9001",)
    BotState(setup.path, "default", 777).save_catalog(321, Catalog(777, (CITY, SEA, PETS, twin)), "2026-12-17 15:00")
    page._load_state()
    page.render()
    assert page.folders.get_children() == ("1:1", "1:2", "1:3", "1:4")
    assert row(page, CITY) == row(page, twin) == "同名，暂不能扫描" and row(page, SEA) == "未扫描"
    # The old result cannot be told apart, so neither twin shows or offers it.
    assert page.checked == {"海边旅行", "宠物日常"} and page.items.get_children() == ()
    page.folders.update()
    for folder in (twin, SEA):
        box = page.folders.bbox(f"{folder.page}:{folder.number}")
        page._click_folder(SimpleNamespace(y=box[1] + 2))
    assert page.checked == {"宠物日常"} and page.secondary.cget("text") == "扫描 1 个"
    page._tick_folders(True)
    assert page.checked == {"海边旅行", "宠物日常"}


def test_a_scanned_folder_that_is_now_empty_offers_nothing_and_blocks_nothing(setup):
    saved(setup.path, done(CITY, item(CITY, 1), keywords=("旧词",)), done(SEA, item(SEA, 11)))
    BotState(setup.path, "default", 777).save_catalog(
        321, Catalog(777, (Folder(1, "城市夜景", 0, 1), SEA, PETS)), "2026-12-17 15:00")
    page = setup.make()
    page._tick_folders(True)
    assert row(page, CITY) == "空" and "城市夜景是空的" in page.info.cget("text")
    # Its old files and old keywords no longer count: nothing to refilter, the other folder downloads.
    assert page.items.get_children() == ("photo:9011",) and "上次核实" not in page.item_count.cget("text")
    assert page.primary.cget("text").startswith("下载 1 个 · ") and page.secondary.cget("text") == "扫描 1 个"


def test_a_folder_that_changed_and_came_back_to_its_old_count_asks_for_a_rescan(setup):
    saved(setup.path, done(CITY, item(CITY, 1)))
    state = BotState(setup.path, "default", 777)
    for city in (Folder(1, "城市夜景", 0, 1), CITY):  # 3 -> 0 -> 3: new files, same count.
        state.save_catalog(321, Catalog(777, (city, SEA, PETS)), "2026-12-17 15:00")
    page = setup.make()
    assert row(page, CITY) == "有变化，需重扫"
    page.checked = {"城市夜景"}
    page.render()
    assert page.items.item("photo:9001", "values")[4] == "上次核实" and page.secondary.cget("text") == "扫描 1 个"
    # Only a complete rescan makes the folder current again.
    state.save_folder(321, done(CITY, item(CITY, 2)))
    page._load_state()
    page.render()
    assert row(page, CITY) == "✓ 1 个附件" and page.items.item("photo:9002", "values")[4] == ""
