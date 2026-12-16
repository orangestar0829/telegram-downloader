"""Exercise the account-bound dialog offline; never open a real Telegram session."""
from concurrent.futures import Future
from dataclasses import replace
from pathlib import Path
from threading import Event, Thread
from unittest.mock import Mock

import pytest

from tests.bot_fixtures import DEMO, SMALL, enabled

from tests.test_gui_smoke import _descendants, _tk_root, tk_window
from tgdl.miaomiao_bot import BotError, Catalog, Folder, Item, Manifest
from tgdl.miaomiao_ui import MiaomiaoDialog
from tgdl.miaomiao_bridge import CatalogScope
from tgdl.miaomiao_batch import BatchResult
from tgdl.miaomiao_queue import DownloadReport


FOLDERS = (Folder(1, "植物", 8, 1), Folder(12, "风景", 35, 2))
CATALOG = Catalog(70, FOLDERS)
LOGIN = Mock(account_id="A", telegram_id=321)
LOGIN.app._selected_view_account.return_value = "A"
LOGIN.current.return_value = True
SCOPE = CatalogScope(CATALOG, "A", 321, "@example_bot", 1, Path.cwd(), LOGIN, SMALL.pin)
MEDIA = (Item(FOLDERS[1], 301, None, 2048, "video", "lake.mp4", 9901),
         Item(FOLDERS[1], 302, None, None, "photo", "tree.jpg", 9902))
MANIFEST = Manifest(70, MEDIA, 4, (FOLDERS[1],), received=35, filtered_groups=2)


def _done(value):
    future = Future()
    future.set_result(value)
    return future


@pytest.fixture
def dialog():
    """Mock just the widget boundary so state/selection checks run on headless CI."""
    d = object.__new__(MiaomiaoDialog)
    for attr in ("window", "_bot", "_folder", "_words", "_tree", "_status", "_summary",
                 "_identity", "_bot_entry", "_word_entry", "_load", "_trial", "_stop",
                 "_account_header", "_tabs", "_picker", "_folder_count", "_folder_clear", "_folder_all", "_media_clear",
                 "_media_all", "_media_bar", "_media_count", "_scan", "_restore", "_download"):
        setattr(d, attr, Mock())
    d._size_tab_content = Mock()
    d._fit_media_columns = Mock()
    d._generation = 0
    d._batch = d._confirming = False
    d._account_label = "测试账号"
    d._scope = d._catalog = d._result = d._request = None
    d._batch_submit = Mock()
    d._picker.get_children.return_value = ()
    d._picker.selection.return_value = d._tree.selection.return_value = ()
    d.busy = d._closing = False
    d._cancel = Event()
    d._interrupt = Mock()
    d._bot.get.return_value = " @example_bot "
    d._words.get.return_value = "赞助， 广告,赞助"
    d._folder.current.return_value = -1
    d._tree.get_children.return_value = ()
    d._submit = Mock(return_value=_done(SCOPE))
    return d


def test_single_selection_preview_never_submits_for_download(dialog):
    dialog._start("folders")
    action, = dialog._submit.call_args.args
    options = dialog._submit.call_args.kwargs
    assert action == "folders" and options["folders"] == ()
    assert options["expected_bot_id"] is None and options["bot"] == "@example_bot"
    dialog._trial.configure.assert_called_with(state="disabled")
    dialog._start("preview")
    dialog._start("download")
    assert dialog._submit.call_count == 1
    dialog._folder.current.return_value = 1
    dialog._submit.return_value = _done(MANIFEST)
    dialog._start("preview")
    action, = dialog._submit.call_args.args
    options = dialog._submit.call_args.kwargs
    assert action == "preview" and options["folders"] == (FOLDERS[1],)
    assert options["expected_bot_id"] == 70 and options["keywords"] == ("赞助", "广告")
    assert dialog._submit.call_count == 2
    assert dialog._tree.insert.call_count == 2
    assert dialog._tree.insert.call_args.kwargs["values"] == (302, "图片", "tree.jpg", "未知")
    summary = dialog._summary.configure.call_args.kwargs["text"]
    for part in ("35 条消息", "过滤 2 组", "保留 2 个附件", "2.0 KiB", "1 个大小未知"):
        assert part in summary


def test_catalog_numbers_all_44_rows_but_submits_original_page_local_folder(dialog):
    # Even folders with identical names and counts must remain distinguishable.
    folders = tuple(Folder(i % 10 + 1, "同名", 8, i // 10 + 1) for i in range(44))
    dialog._submit.return_value = _done(replace(SCOPE, catalog=Catalog(70, folders)))
    dialog._start("folders")
    labels = next(call.kwargs["values"] for call in dialog._folder.configure.call_args_list
                  if call.kwargs.get("values"))
    assert labels == tuple(f"{n} · 同名（8 条）" for n in range(1, 45))

    for ordinal in (1, 10, 11, 12, 20, 21, 40, 41, 44):
        index = ordinal - 1
        dialog._folder.current.return_value = index
        dialog._submit.return_value = _done(Manifest(70, (), 0, (folders[index],)))
        dialog._start("preview")
        selected, = dialog._submit.call_args.kwargs["folders"]
        assert selected is folders[index]
        assert (selected.page, selected.number) == (index // 10 + 1, index % 10 + 1)


def test_bad_handle_blank_keywords_and_mismatched_manifest_fail_closed(dialog):
    dialog._bot.get.return_value = "https://example.invalid/?start=abc"
    dialog._start("folders")
    dialog._submit.assert_not_called()
    assert not dialog.busy
    dialog._bot.get.return_value = "@example_bot"
    dialog._submit.return_value = _done(replace(SCOPE, generation=2))
    dialog._start("folders")
    dialog._folder.current.return_value = 1
    dialog._words.get.return_value = "，, "
    dialog._start("preview")
    assert dialog._submit.call_count == 1
    dialog._words.get.return_value = "赞助"
    dialog._submit.return_value = _done(Manifest(71, MEDIA, 0, (FOLDERS[1],)))
    dialog._start("preview")
    dialog._tree.insert.assert_not_called()
    assert "不符" in dialog._status.configure.call_args.kwargs["text"]


@pytest.mark.parametrize("close", [True, False])
def test_worker_progress_and_cancellation_do_not_touch_tk_or_reopen_results(dialog, close):
    future = dialog._submit.return_value = Future()
    dialog._start("folders")
    dialog._start("folders")
    dialog._submit.assert_called_once()
    options = dialog._submit.call_args.kwargs
    before = dialog._status.configure.call_count
    worker = Thread(target=options["status"], args=("目录 2/5",))
    worker.start()
    worker.join()
    assert dialog._status.configure.call_count == before
    _, poll, *args = dialog.window.after.call_args.args
    poll(*args)
    dialog._status.configure.assert_called_with(text="目录 2/5")
    dialog.close() if close else dialog.cancel()
    assert options["cancel"].is_set()
    dialog.cancel()
    dialog._interrupt.assert_called_once_with(options["cancel"])
    future.set_result(CATALOG)
    poll(*args)
    assert not dialog.busy and dialog._catalog is None
    assert dialog.window.destroy.called == close


def test_themed_trial_tk_150_percent_narrow_layout_and_reset():
    _, root = _tk_root()
    try:
        root.tk.call("tk", "scaling", 2.0)  # 144 dpi = Windows 150%.
        submit = Mock(side_effect=[_done(replace(SCOPE, generation=3)), _done(MANIFEST)])
        d = MiaomiaoDialog(root, "测试账号", submit)
        root.update()
        submit.assert_not_called()
        assert d._words.get() == "赞助" and d._trial.instate(("disabled",))
        assert d._trial.cget("style") == "Accent.TButton"
        d._bot.set("@example_bot")
        d._load.invoke()
        assert d._folder.current() == -1 and d._trial.instate(("disabled",))
        d._folder.current(1)
        d._folder.event_generate("<<ComboboxSelected>>")
        root.update()
        d._trial.invoke()
        assert len(d._tree.get_children()) == 2
        width, height = d.window.minsize()
        d.window.geometry(f"{width}x{height}")
        root.update()
        for button in (d._load, d._trial, d._stop):
            assert button.winfo_viewable()
            assert button.winfo_width() >= button.winfo_reqwidth()
            assert button.winfo_rootx() + button.winfo_width() <= d.window.winfo_rootx() + width
            assert button.winfo_rooty() + button.winfo_height() <= d.window.winfo_rooty() + height
        assert all("下载" not in child.cget("text") for child in _descendants(d.window)
                   if child.winfo_class() == "TButton" and child.winfo_viewable())
        d._words.set("推广")
        assert not d._tree.get_children()
        d._bot.set("@different_bot")
        assert d._catalog is None and not d._folder.get() and d._trial.instate(("disabled",))
        d.close()
    finally:
        root.destroy()


@pytest.mark.parametrize("dpi", [96, 144])
def test_only_bot_tabs_have_equal_width(dpi):
    _, root = _tk_root()
    try:
        root.tk.call("tk", "scaling", dpi / 72)
        from tkinter import TclError, ttk

        dialog = MiaomiaoDialog(root, "测试账号", Mock(), batch_submit=Mock())
        dialog._tabs.tab(1, state="normal")
        style = ttk.Style(root)
        assert style.lookup("TNotebook", "mintabwidth") in ("", 0, "0")
        tabs = dialog._tabs

        def name_at(x):
            try:
                return tabs.index(f"@{x},8")
            except TclError:
                return None

        for state in (0, 1):
            tabs.select(state)
            root.update()
            widths = [0, 0]
            for x in range(tabs.winfo_width()):
                index = name_at(x)
                if index is not None:
                    widths[index] += 1
            assert widths[0] == widths[1] > 0
    finally:
        root.destroy()


@pytest.mark.parametrize("dpi", [96, 144])
@pytest.mark.parametrize("status_lines", [1, 3])
def test_bot_tabs_keep_window_size_and_give_space_to_visible_tables(dpi, status_lines):
    _, root = _tk_root()
    try:
        root.tk.call("tk", "scaling", dpi / 72)
        from tgdl import ui_theme

        root.geometry(f"520x240+80+{root.winfo_screenheight() - 270}")
        root.update()
        d = MiaomiaoDialog(root, "测试账号", Mock(), batch_submit=Mock())
        d._tabs.tab(1, state="normal")
        root.update()
        assert d.window.winfo_rooty() + d.window.winfo_height() <= root.winfo_screenheight()
        p = ui_theme.ensure_theme(root).px

        def geometry():
            return (d.window.winfo_x(), d.window.winfo_y(),
                    d.window.winfo_width(), d.window.winfo_height())

        def within(widget):
            y = widget.winfo_rooty() - d.window.winfo_rooty()
            assert widget.winfo_viewable() and y >= 0
            assert y + widget.winfo_height() <= d.window.winfo_height()
            assert widget.winfo_width() >= widget.winfo_reqwidth()

        def compare_tabs(required_window=None):
            d._tabs.select(0)
            root.update()
            before = geometry()
            if required_window is not None:
                assert before[2:] == required_window
            single_h = d._tabs.winfo_height()
            single_media_h = d._tree.winfo_height()
            single_scrolls = bool(d._content_scrollbar.winfo_manager())
            within(d._trial)
            within(d._stop)
            d._tabs.select(1)
            root.update()
            assert geometry() == before
            batch_h = d._tabs.winfo_height()
            assert single_h < batch_h - p(30)
            if not single_scrolls and not d._content_scrollbar.winfo_manager():
                assert d._tree.winfo_height() < single_media_h
            d._status.configure(text="\n".join(f"合成扫描状态 {i}" for i in range(status_lines)))
            root.update()
            for widget in (d._scan, d._restore, d._download, d._stop, d._status):
                within(widget)
            for tree, count in ((d._picker, 44), (d._tree, 90)):
                tree.delete(*tree.get_children())
                for row in range(count):
                    tree.insert("", "end", values=(row, "合成项", row))
                tree.yview_moveto(0)
                root.update()
                assert tree.yview()[1] < 1
                tree.yview_moveto(1)
                root.update()
                assert tree.yview()[1] == 1
                _, row_top, _, row_height = tree.bbox(tree.get_children()[-1])
                assert row_top >= 0 and row_top + row_height <= tree.winfo_height()
            picker_h, media_h = d._picker.winfo_height(), d._tree.winfo_height()
            d._tabs.select(0)
            root.update()
            assert geometry() == before
            return picker_h, media_h

        compare_tabs()
        width, height = d.window.minsize()
        d.window.geometry(f"{width}x{height}")
        short = compare_tabs((width, height))
        tall_h = min(height + p(150), root.winfo_screenheight() - p(48))
        if tall_h > height + p(60):
            d.window.geometry(f"{width}x{tall_h}")
            root.update()
            # Windows may clamp the requested height to its usable work area.
            actual_tall = d.window.winfo_height()
            assert actual_tall > height
            tall = compare_tabs((width, actual_tall))
            assert all(t > s for t, s in zip(tall, short))
    finally:
        root.destroy()


@pytest.mark.parametrize("height", [480, 600, 664])
def test_short_bot_work_area_keeps_footer_and_reveals_keyboard_targets(height, monkeypatch):
    from tgdl import miaomiao_ui as ui

    _, root = _tk_root()
    try:
        root.tk.call("tk", "scaling", 2.0)
        monkeypatch.setattr(ui, "primary_client_area", lambda *_: ui.ClientArea(0, 0, 950, height))
        d = MiaomiaoDialog(root, "测试账号", Mock(), batch_submit=Mock())
        d._tabs.tab(1, state="normal")
        root.update()
        before = (d.window.winfo_width(), d.window.winfo_height())
        assert before[1] == height
        d._tabs.select(1)
        root.update()
        d._status.configure(text="已核对目录\n等待清单\n可以取消")
        root.update()
        canvas = d._content_canvas
        assert d._content_scrollbar.winfo_manager() == "grid"
        assert canvas.winfo_pixels(canvas.cget("yscrollincrement")) == 0
        old_extent = int(canvas.itemcget(d._content_window, "height"))
        d._summary.configure(text="媒体清单\n摘要变为两行")
        root.update()
        assert int(canvas.itemcget(d._content_window, "height")) > old_extent
        for w in (d._status, d._stop, d._scan, d._download, d._restore):
            y = w.winfo_rooty() - d.window.winfo_rooty()
            assert w.winfo_viewable() and 0 <= y <= height - w.winfo_height()

        def focus_visible(widget):
            widget.focus_force()
            root.update()
            assert root.focus_get() is widget
            y = widget.winfo_rooty() - canvas.winfo_rooty()
            assert 0 <= y <= canvas.winfo_height() - widget.winfo_height()

        for widget, count in ((d._picker, 44), (d._tree, 90)):
            rows = [widget.insert("", "end", values=(row, "合成", row)) for row in range(count)]
            root.update()
            focus_visible(widget)
            widget.yview_moveto(1)
            _, y, _, h = widget.bbox(rows[-1])
            assert 0 <= y <= widget.winfo_height() - h
        assert canvas.yview()[0] > 0
        focus_visible(d._bot_entry)
        focus_visible(d._tabs)
        d._tabs.select(0)
        root.update()
        focus_visible(d._word_entry)
        assert (d.window.winfo_width(), d.window.winfo_height()) == before
    finally:
        root.destroy()


def _result(count=2):
    first = Manifest(70, (), 8, FOLDERS[:1], 8, 1)
    manifest = replace(MANIFEST, completed=FOLDERS, received=43, filtered=12, filtered_groups=3)
    return BatchResult(manifest if count == 2 else first, (first, MANIFEST)[:count], "A", 321, 1,
                       FOLDERS, ("赞助", "广告"), "digest", high=304, plugin_pin=SMALL.pin)


def _batch(dialog):
    dialog._start("folders")
    dialog._tabs.index.return_value = 1
    dialog._change_tab()
    assert not dialog._picker.selection_set.called
    dialog._start("scan")
    dialog._start("restore")
    dialog._batch_submit.assert_not_called()
    dialog._picker.selection.return_value = ("1", "0")  # arbitrary click order
    dialog._change_folders()


def test_batch_in_catalog_order_no_implicit_download_and_confirm_subset(dialog, monkeypatch):
    _batch(dialog)
    dialog._batch_submit.return_value = _done(_result())
    dialog._start("scan")
    action, = dialog._batch_submit.call_args.args
    req = dialog._batch_submit.call_args.kwargs["request"]
    assert action == "scan" and req.selected == FOLDERS
    assert req.scope == SCOPE and req.keywords == ("赞助", "广告")
    assert dialog._batch_submit.call_count == 1
    summary = dialog._summary.configure.call_args.kwargs["text"]
    assert "Bot 报告 43" in summary and "广告媒体 12" in summary and "保留 2 个附件" in summary
    ask = Mock(return_value=False)
    monkeypatch.setattr("tgdl.miaomiao_ui.messagebox.askyesno", ask)
    dialog._confirm_download()
    dialog._tree.selection.return_value = ("0", "1")
    dialog._media_changed()
    dialog._download.configure.assert_called_with(state="disabled")
    dialog._confirm_download()
    ask.assert_not_called()  # no choice or unknown size
    dialog._tree.selection.return_value = ("0",)
    dialog._media_changed()
    dialog._download.configure.assert_called_with(state="normal")
    dialog._confirm_download()
    assert ask.call_args.kwargs["default"] == "no"
    text = ask.call_args.args[1]
    for value in ("测试账号", "321", "@example_bot", "70", "1、2", "文件夹 2", "1 / 2", "2.0 KiB",
                  "每个文件保存后须至少剩余 10 GiB", "暂停后需重新确认"):
        assert value in text
    assert dialog._batch_submit.call_count == 1
    ask.return_value = True
    dialog._batch_submit.return_value = _done(DownloadReport(1, 0, 0, 0))
    dialog._confirm_download()
    action, = dialog._batch_submit.call_args.args
    ticket = dialog._batch_submit.call_args.kwargs["ticket"]
    assert dialog._batch_submit.call_count == 2 and action == "download"
    assert ticket.selected_items == (MEDIA[0],) and ticket.account_id == "A" and ticket.user_id == 321
    assert ticket.manifest == _result().manifest
    assert "已下载 1" in dialog._status.configure.call_args.kwargs["text"]


def test_confirmation_cannot_follow_changed_selection_or_filters(dialog, monkeypatch):
    _batch(dialog)
    dialog._batch_submit.return_value = _done(_result())
    dialog._start("restore")
    dialog._tree.selection.return_value = ("0",)

    def switch(*args, **kwargs):
        dialog._picker.selection.return_value = ("1",)
        return True

    monkeypatch.setattr("tgdl.miaomiao_ui.messagebox.askyesno", switch)
    dialog._confirm_download()
    dialog._change_folders()
    assert not dialog._complete()
    assert dialog._batch_submit.call_count == 1
    dialog._download.configure.assert_called_with(state="disabled")


def test_explicit_restore_then_confirm_resume_never_downloads(dialog, monkeypatch):
    _batch(dialog)
    prefix = _result(1)
    dialog._batch_submit.return_value = _done(prefix)
    dialog._start("restore")
    dialog._batch_submit.assert_called_once()
    assert not dialog._complete()
    assert dialog._scan.configure.call_args.kwargs["text"] == "继续扫描"
    dialog._download.configure.assert_called_with(state="disabled")
    ask = Mock(side_effect=[False, True])
    monkeypatch.setattr("tgdl.miaomiao_ui.messagebox.askyesno", ask)
    dialog._start("scan")
    dialog._batch_submit.assert_called_once()
    dialog._batch_submit.return_value = _done(_result())
    dialog._start("scan")
    assert ask.call_args.kwargs["default"] == "no"
    assert dialog._batch_submit.call_args.kwargs["completed"] is prefix
    assert dialog._complete()
    assert [c.args[0] for c in dialog._batch_submit.call_args_list] == ["restore", "scan"]


def test_cancel_keeps_only_confirmed_prefix_and_drops_late_success(dialog):
    _batch(dialog)
    future = dialog._batch_submit.return_value = Future()
    dialog._start("scan")
    options = dialog._batch_submit.call_args.kwargs
    options["on_checkpoint"](_result(1))
    options["status"]("文件夹 2/2")
    _, poll, *args = dialog.window.after.call_args.args
    poll(*args)
    dialog._status.configure.assert_called_with(text="文件夹 2/2")
    dialog.cancel()
    dialog._interrupt.assert_called_once_with(options["cancel"])
    future.set_result(_result())
    poll(*args)
    assert dialog._result == _result(1) and not dialog._complete()
    dialog._download.configure.assert_called_with(state="disabled")
    assert dialog._batch_submit.call_count == 1


@pytest.mark.parametrize("changes", [
    dict(telegram_id=444), dict(account_id="B"), dict(generation=2),
    dict(selected=FOLDERS[::-1]), dict(keywords=("other",)),
    dict(manifest=replace(_result().manifest, bot_id=99)),
])
def test_wrong_snapshot_never_unlocks_download(dialog, changes):
    _batch(dialog)
    dialog._batch_submit.return_value = _done(replace(_result(), **changes))
    dialog._start("restore")
    assert not dialog._complete() and not dialog._tree.insert.called
    dialog._download.configure.assert_called_with(state="disabled")


def test_batch_tk_150_percent_selection_layout_and_keyboard(monkeypatch):
    _, root = _tk_root()
    try:
        root.tk.call("tk", "scaling", 2.0)
        batch = Mock(return_value=_done(replace(_result(), generation=3, keywords=("赞助",))))
        submit = Mock(return_value=_done(replace(SCOPE, generation=3)))
        d = MiaomiaoDialog(root, "测试账号", submit, batch_submit=batch)
        d._bot.set("@example_bot")
        d._load.invoke()
        d._tabs.select(1)
        root.update()
        assert not d._picker.selection() and d._scan.instate(("disabled",))
        d._folder_all.invoke()
        root.update()
        d._scan.invoke()
        root.update()
        assert d._tree.get_children() == ("0", "1") and not d._tree.selection()
        d._tree.selection_set("0")
        root.update()
        assert not d._download.instate(("disabled",))
        width, height = d.window.minsize()
        d.window.geometry(f"{width}x{height}")
        root.update()
        for widget in (d._load, d._picker, d._tree, d._scan, d._restore, d._stop, d._download):
            if widget in (d._picker, d._tree) and d._content_scrollbar.winfo_manager():
                widget.focus_force()
                root.update()
            assert widget.winfo_viewable() and widget.winfo_height() > 1
            assert widget.winfo_rootx() + widget.winfo_width() <= d.window.winfo_rootx() + width
            assert widget.winfo_rooty() + widget.winfo_height() <= d.window.winfo_rooty() + height
            if widget.winfo_class() == "TButton":
                assert widget.winfo_width() >= widget.winfo_reqwidth()
        d._words.set("广告")
        assert not d._tree.get_children() and d._download.instate(("disabled",))
        d.close()
    finally:
        root.destroy()



@pytest.mark.parametrize("stop", ["none", "drain-retry", "drain-reference", "interrupt"])
def test_offline_dialog_to_synthetic_bot_then_durable_confirmed_transfer(dialog, tmp_path, monkeypatch, stop):
    """Use production routing, parser, persistent queue, ledger, slots and native publication."""
    import asyncio
    from types import SimpleNamespace

    from tests.test_manual_account_actions import manual_app
    from tests.test_miaomiao_batch import CATALOG as SCRIPT, Chat, FIRST, SECOND
    from tests.test_miaomiao_bot import HANDLE, NOW, page
    from tgdl import miaomiao_bot, miaomiao_queue
    from tgdl.miaomiao_bridge import run_queued_batch, submit_batch
    from tgdl.slots import SlotCoordinator, make_plan

    state = tmp_path / "state"
    monkeypatch.setattr("tgdl.gui.data_dir", lambda: state)
    monkeypatch.setattr("tgdl.miaomiao_bridge.data_dir", lambda: state)
    monkeypatch.setattr("tgdl.manual_queue_ui.data_dir", lambda: state)
    monkeypatch.setattr(miaomiao_queue, "data_dir", lambda: state)
    monkeypatch.setattr(miaomiao_queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=20 * 1024**3))
    monkeypatch.setattr(miaomiao_bot, "_POLL_SECONDS", 0)
    monkeypatch.setattr(miaomiao_bot, "_REPLY_TIMEOUT", 1)
    app, owner, runtime, pump, _ = manual_app(tmp_path)
    enabled(state, owner.id, DEMO)
    app._slots = SlotCoordinator()
    # This is the single-lane drain test; separate tests require three-way overlap.
    app._slots.configure(make_plan([(owner.id, 1, [])]))
    app._register_download_source(miaomiao_queue.SOURCE_KEY, run_queued_batch)
    app._miaomiao_button = Mock()
    runtime.client = chat = Chat(FIRST, SECOND, start=200)
    chat.base = 100
    chat.script[:0] = [
        [page(101, n, len(SCRIPT.folders), 2,
              [(f.number, f.name, f.count) for f in SCRIPT.folders if f.page == n])]
        for n in (1, 2)]
    transfers, marks = [], []

    async def write_synthetic_bytes(media, *, file, progress_callback):
        assert app._slots.base_in_use(owner.id) == 1
        transfers.append(media.document.id)
        if stop != "none" and len(transfers) == 1:
            job, = app._queued_active.values()
            assert job.transfer and app._miaomiao_button not in app._manual_jobs
            if stop == "interrupt":
                job.cancel()
                await asyncio.sleep(0.05)
                pytest.fail("explicit interruption did not cancel the active file")
            job.stop.set()
            runtime._manual_drain_requested = True
            runtime.stop_event.set()
            runtime.status = "正在停止"
            if stop == "drain-reference":
                from telethon.errors import FileReferenceExpiredError
                raise FileReferenceExpiredError(None)
            raise OSError("synthetic retry")
        payload = b"X" * media.document.size
        Path(file).write_bytes(payload)
        progress_callback(len(payload), len(payload))
        return file

    chat.download_media = write_synthetic_bytes
    dialog._embedded = True
    dialog._preferences = None
    dialog._rendered_items = ()
    dialog._submitted_selection = None
    for name in ("_alias", "_alias_entry", "_save_alias", "_target"):
        setattr(dialog, name, Mock())
    dialog._tree.selection.side_effect = lambda: tuple(marks)
    dialog._tree.selection_set.side_effect = lambda rows: marks.__setitem__(slice(None), rows)
    dialog._tree.delete.side_effect = lambda *_: marks.clear()
    dialog._account_label = "fixture"
    dialog._bot.get.return_value = HANDLE
    dialog._words.get.return_value = "赞助"
    dialog._submit = lambda action, **kw: app._submit_miaomiao_trial(owner.id, action, **kw)
    dialog._batch_submit = lambda action, **kw: submit_batch(app, owner.id, action, **kw)
    dialog._interrupt = app._interrupt_miaomiao_trial
    dialog._ask = Mock(side_effect=AssertionError("an extra transfer confirmation appeared"))

    async def finish_ui():
        await app.loop.drain()
        pump()
        _, poll, *args = dialog.window.after.call_args.args
        poll(*args)
        assert not dialog.busy

    async def finish_transfer():
        await finish_ui()
        assert app._manual_transfer_busy()
        assert "已加入 TGD 下载队列" in dialog._status.configure.call_args.kwargs["text"]
        await app.loop.drain()
        pump()
        assert not app._manual_jobs and not app._queued_active

    async def scenario():
        dialog._start("folders")
        await finish_ui()
        assert dialog._catalog == replace(SCRIPT, display_name="示例 测试 bot")
        dialog._tabs.index.return_value = 1
        dialog._change_tab()
        dialog._picker.selection.return_value = ("1", "0")
        dialog._start("scan")
        await finish_ui()
        assert dialog._complete() and chat.starts == 3
        assert dialog._result.manifest.completed == (FIRST, SECOND)
        assert len(dialog._result.manifest.items) == 44 and dialog._result.manifest.filtered == 4
        assert not list(state.rglob("downloads-*.sqlite3")) and not app._manual_queue.pending(owner.id)
        callbacks = list(chat.actions)
        marks[:] = ["9"] if stop == "none" else ["9", "10"]
        dialog._confirm_download()
        assert not transfers and not list(state.rglob("downloads-*.sqlite3"))
        await finish_transfer()
        assert len(list(state.rglob("downloads-*.sqlite3"))) == 1
        dest = tmp_path / "b-download/Bot/777/1-1/videos" / f"{NOW:%Y%m%d}_211.mp4"
        if stop == "interrupt":
            assert transfers == [211] and not dest.exists()
            assert app._manual_queue.pending(owner.id)[0][-1] == 2
            return
        if stop.startswith("drain-"):
            assert transfers == [211, 211] and dest.read_bytes() == b"X" * 10
            assert not (dest.parent / f"{NOW:%Y%m%d}_212.mp4").exists()
            assert app._manual_queue.pending(owner.id)[0][-1] == 1
            return
        assert transfers == [211], (dialog._status.configure.call_args, app.logs)
        assert dest.read_bytes() == b"X" * 10
        assert not app._manual_queue.pending(owner.id)
        marks.clear()
        dialog._start("restore")
        await finish_ui()
        assert dialog._complete() and len(marks) == 44
        marks[:] = ["9"]
        dialog._confirm_download()
        await finish_transfer()
        assert any("已跳过 1" in line for account, line in app.logs if account == owner.id)
        assert chat.actions == callbacks and transfers == [211]

    asyncio.run(scenario())


def test_new_login_after_restore_before_tk_paint_does_not_expose_media(dialog, monkeypatch):
    _batch(dialog)
    future = dialog._batch_submit.return_value = Future()
    dialog._start("restore")
    _, poll, *args = dialog.window.after.call_args.args
    future.set_result(_result())
    monkeypatch.setattr(LOGIN.current, "return_value", False)
    poll(*args)
    assert dialog._scope is None and dialog._catalog is None and dialog._result is None
    assert "重新读取文件夹" in dialog._status.configure.call_args.kwargs["text"]
    dialog._tree.insert.assert_not_called()
    dialog._download.configure.assert_called_with(state="disabled")


def test_hidden_album_proof_is_not_a_second_download_choice(dialog, monkeypatch):
    _batch(dialog)
    album_item = replace(MEDIA[0], grouped_id=22)
    duplicate = replace(album_item, message_id=399)
    part = replace(MANIFEST, items=(album_item,), album_members=(album_item, duplicate))
    result = _result()
    result = replace(result, manifest=replace(result.manifest, items=part.items, album_members=part.album_members),
                     folders=(result.folders[0], part))
    dialog._batch_submit.return_value = _done(result)
    dialog._start("restore")
    dialog._tree.insert.assert_called_once()
    dialog._tree.selection.return_value = ("0",)
    monkeypatch.setattr("tgdl.miaomiao_ui.messagebox.askyesno", Mock(return_value=True))
    dialog._batch_submit.return_value = _done(DownloadReport(1, 0, 0, 0))
    dialog._confirm_download()
    ticket = dialog._batch_submit.call_args.kwargs["ticket"]
    assert ticket.manifest is result.manifest
    assert ticket.manifest.album_members == (album_item, duplicate)
    assert ticket.selected_items == (album_item,)


@pytest.mark.parametrize("action", ["restore", "scan"])
@pytest.mark.parametrize("change", ["relogin", "stop"])
def test_queued_checkpoint_rechecks_before_sqlite_open(dialog, tmp_path, monkeypatch, action, change):
    """The default pool can remain busy until the same slot belongs to a new login."""
    import asyncio
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_batch as batch
    from tgdl.miaomiao_bridge import LoginPin, submit_batch

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._miaomiao_button = Mock()
    client = runtime.client = SimpleNamespace(
        session=object(), _self_id=222, get_me=AsyncMock(return_value=SimpleNamespace(id=222)),
        get_entity=AsyncMock(), send_message=AsyncMock(), download_media=AsyncMock())
    login = LoginPin.capture(app, app._pin_manual_action(), 222)
    scope = replace(SCOPE, account_id=owner.id, telegram_id=222, login=login)
    enabled(tmp_path, owner.id, SMALL)
    monkeypatch.setattr("tgdl.miaomiao_bridge.data_dir", lambda: tmp_path)
    monkeypatch.setattr("tgdl.miaomiao_ui.messagebox.askyesno", Mock(return_value=True))
    dialog._submit.return_value = _done(scope)
    _batch(dialog)
    dialog._batch_submit = lambda op, **kw: submit_batch(app, owner.id, op, **kw)
    request = dialog._selection()
    empty, path = batch._plan(scope.bot_username, scope.catalog, request.selected, request.keywords,
                              owner.id, 222, scope.generation, tmp_path / "miaomiao", SMALL)
    item = Item(FOLDERS[0], 11, None, 12, "video", "offline.mp4", 888)
    part = Manifest(70, (item,), 7, FOLDERS[:1], 8, 1)
    batch._save(path, empty, part, 12)
    connect = Mock(wraps=batch.sqlite3.connect)
    monkeypatch.setattr(batch.sqlite3, "connect", connect)

    async def finish():
        await app.loop.drain()
        pump()
        _, poll, *args = dialog.window.after.call_args.args
        poll(*args)
        assert not dialog.busy and not app._manual_jobs

    async def scenario():
        pool = ThreadPoolExecutor(max_workers=1)
        loop = asyncio.get_running_loop()
        loop.set_default_executor(pool)
        dialog._start("restore")
        await finish()
        connect.assert_called_once()
        client.get_me.assert_not_awaited()
        assert dialog._result.manifest.completed == FOLDERS[:1]
        connect.reset_mock()
        dialog._tree.insert.reset_mock()

        release, queued = Event(), asyncio.Event()
        blocker = loop.run_in_executor(None, release.wait, 5)
        submit = pool.submit

        def notify(*args, **kwargs):
            future = submit(*args, **kwargs)
            queued.set()
            return future

        monkeypatch.setattr(pool, "submit", notify)
        try:
            dialog._start(action)
            await asyncio.wait_for(queued.wait(), 2)
            assert not blocker.done()
            if change == "relogin":
                runtime.client = SimpleNamespace(session=object(), _self_id=223, get_me=AsyncMock())
            else:
                dialog._cancel.set()  # No task.cancel(): exercise the queued worker's own guard.
        finally:
            release.set()
            await blocker
        await finish()
        connect.assert_not_called()
        dialog._tree.insert.assert_not_called()
        client.get_entity.assert_not_awaited()
        client.send_message.assert_not_awaited()
        client.download_media.assert_not_awaited()
        if change == "relogin":
            runtime.client.get_me.assert_not_awaited()
            assert dialog._scope is None and dialog._result is None
            assert "重新读取文件夹" in dialog._status.configure.call_args.kwargs["text"]

    asyncio.run(scenario())


def test_embedded_bot_adds_verified_folders_and_hands_off_once(tmp_path, tk_window):
    from tkinter import ttk

    _tk, root = tk_window
    root.tk.call("tk", "scaling", 2.0)
    root.geometry("939x664")
    initial_rpc, batch_rpc, cancel = Mock(), Mock(), Mock()
    prefs = enabled(tmp_path, "A".lower(), SMALL)
    prefs.remember("@example_bot")
    tabs = ttk.Notebook(root)
    tab = ttk.Frame(tabs)
    tabs.add(tab, text="Bot")
    tabs.pack(fill="both", expand=True)
    d = MiaomiaoDialog(tab, "测试账号", initial_rpc, batch_submit=batch_rpc,
                     interrupt=cancel, embedded=True, preferences=prefs)
    d.window.pack(fill="both", expand=True)
    root.update()
    try:
        assert d._bot.get() == "@example_bot" and d._batch
        initial_rpc.assert_not_called()
        batch_rpc.assert_not_called()
        folders = (Folder(1, "one", 1, 1), Folder(2, "two", 3, 1))
        scope = replace(SCOPE, generation=d._generation,
                        catalog=Catalog(70, folders, "验证后的默认 Bot"), output_dir=tmp_path / "out")
        d._accept_catalog(scope)
        d._alias.set("我的资源")
        d._remember_alias()
        assert prefs.alias(70) == "我的资源"
        root.update()
        d._picker.selection_set(("0", "1"))
        root.update()
        request = d._selection()
        assert request.selected == folders
        one = Item(folders[0], 103, None, 4, "video", "private.mp4", 101,
                   message_day="20261216", media_suffix=".mp4")
        two = Item(folders[1], 104, None, 4, "photo", "private.jpg", 102,
                   message_day="20261216", media_suffix=".jpg")
        archive = Item(folders[1], 105, None, 5, "archive", "private.zip", 103,
                       archive_suffix=".zip", message_day="20261216", media_suffix=".zip")
        first = Manifest(70, (one,), 0, (folders[0],), 1)
        last = Manifest(70, (two, archive), 0, (folders[1],), 3, count_only=1)
        complete = Manifest(70, (one, two, archive), 0, folders, 4, count_only=1)
        partial_result = BatchResult(first, (first,), "A", 321, d._generation, folders, ("赞助",), "plan", plugin_pin=SMALL.pin)
        entire_result = replace(partial_result, manifest=complete, folders=(first, last))
        scanning = Future()
        batch_rpc.return_value = scanning
        d._start("scan")
        batch_rpc.call_args.kwargs["on_checkpoint"](partial_result)
        d.window.after_cancel(d._timer)
        d._poll(scanning, [], "scan", (), request, [partial_result])
        assert d._tree.get_children() == ("0",) and d._tree.selection() == ("0",)
        assert str(d._download.cget("state")) == "disabled"
        d._tree.selection_remove("0")
        scanning.set_result(entire_result)
        d.window.after_cancel(d._timer)
        d._poll(scanning, [], "scan", (), request, [])
        root.update()
        assert d._tree.get_children() == ("0", "1", "2") and d._tree.selection() == ("1",)
        d._media_all.invoke()
        assert d._tree.selection() == ("0", "1", "2") and d._download.winfo_viewable()
        assert "3 个" in str(d._download.cget("text")) and "压缩包 1 个" in str(d._target.cget("text"))
        d._ask = Mock(side_effect=AssertionError("second consent dialog was opened"))
        batch_rpc.return_value = _done(object())
        d._download.invoke()
        d._download.invoke()
        assert [call.args[0] for call in batch_rpc.call_args_list] == ["scan", "download"]
        accepted = batch_rpc.call_args.kwargs
        assert accepted["display"] == "我的资源" and [item.media_id for item in accepted["ticket"].selected_items] == [101, 102, 103]
        d.close()
        cancel.assert_not_called()
    finally:
        if d.window.winfo_exists():
            d.close()


def test_switching_to_single_trial_clears_old_batch_download_target(dialog):
    d = dialog
    d._embedded = d._batch = True
    d._alias_entry, d._save_alias, d._target = Mock(), Mock(), Mock()
    d._target.configure(text="保存至：示例目录 · 含压缩包 1 个")
    d._tabs.index.return_value = 0
    d._change_tab()
    assert not d._batch
    d._target.configure.assert_called_with(text="")
    d._download.grid_remove.assert_called_once()
    d._submit.assert_not_called()
    d._batch_submit.assert_not_called()


def test_embedded_selection_updates_incrementally_without_second_confirmation(dialog):
    d = dialog
    d._embedded = d._batch = True
    d._rendered_items, d._submitted_selection = (), None
    d._busy_action = "scan"
    d._insert_row = Mock()
    d._check_login = Mock(return_value=True)
    d._launch = Mock()
    d._ask = Mock(side_effect=AssertionError("second consent dialog was opened"))
    d._selection = Mock()
    d._request = d._selection.return_value
    item = MEDIA[0]
    photo = replace(item, message_id=302, kind="photo", media_id=9902)
    archive = replace(item, message_id=303, kind="archive", media_id=9903, archive_suffix=".zip")
    unknown = replace(item, message_id=304, size=None, media_id=9904)
    selected = []
    d._tree.selection.side_effect = lambda: tuple(selected)
    d._tree.selection_set.side_effect = lambda rows: selected.__setitem__(slice(None), rows)
    first = replace(MANIFEST, items=(item,))
    final = replace(first, items=(item, photo, archive, unknown))
    d._display_incremental(first)
    assert selected == ["0"]
    selected.clear()
    d._display_incremental(final)
    assert selected == ["1"] and d._insert_row.call_count == 4
    d._result = Mock(manifest=final)
    d._complete = Mock(return_value=False)
    d._controls = Mock()
    d._pick_media(True)
    assert selected == ["0", "1", "2"]
    d._controls.assert_called_once()
    d._confirm_download()
    d._launch.assert_not_called()
    d._complete.return_value = True
    d._confirm_download()
    d._launch.assert_called_once_with("download", request=d._request, ticket=d._request.ticket.return_value)
    assert d._request.ticket.call_args.args[-1] == (item, photo, archive)
    d._ask.assert_not_called()


def test_bot_plugin_settings_offline_and_version_pinned(tmp_path, tk_window, monkeypatch):
    from tests.bot_fixtures import bundle, plugin
    from tgdl.bot_plugin_ui import PluginDialog
    from tgdl.miaomiao_preferences import BotPreferences

    _tk, root = tk_window
    root.geometry("939x664")
    prefs = BotPreferences(tmp_path / "state", "a")
    submit = Mock(side_effect=AssertionError("must not issue Telegram commands"))
    d = MiaomiaoDialog(root, "Example account", submit, batch_submit=submit, embedded=True, preferences=prefs)
    d.window.pack(fill="both", expand=True)
    root.update()
    assert d._load.instate(("disabled",)) and not d._bot.get()
    assert d._plugin_button.cget("text") == "插件设置"
    source = tmp_path / "fixture.zip"
    source.write_bytes(bundle(list(zip(("manifest.json", "rules.json"), DEMO.files))))
    monkeypatch.setattr("tgdl.bot_plugin_ui.filedialog.askopenfilename", lambda **_: str(source))
    monkeypatch.setattr("tgdl.bot_plugin_ui.messagebox.askyesno", lambda *_, **kw: True)

    def import_and_enable(dialog):
        assert d._confirming and not dialog.table.get_children()
        dialog.import_zip()
        only, = dialog.table.get_children()
        assert dialog.table.set(only, "status") == "未启用" and not prefs.selected()
        dialog.table.selection_set(only)
        dialog.select()
        assert dialog.enable.instate(("!disabled",))
        dialog.change(True)

    monkeypatch.setattr(PluginDialog, "show", import_and_enable)
    d._manage_plugins()
    root.update()
    assert not d._confirming and prefs.selected() == DEMO.pin
    assert d._bot.get() == DEMO.username and d._load.instate(("!disabled",))
    assert d._words.get() == "赞助"
    prefs.store.install(plugin(plugin_version="1.1.0"))
    assert prefs.selected() == DEMO.pin
    monkeypatch.setattr(PluginDialog, "show", lambda dialog: dialog.change(False))
    d._manage_plugins()
    root.update()
    assert not d._bot.get() and not prefs.selected() and d._load.instate(("disabled",))
    submit.assert_not_called()


def test_legacy_progress_notice_leaves_manual_scan_available_but_starts_nothing(dialog):
    _batch(dialog)
    future = dialog._batch_submit.return_value = Future()
    future.set_exception(BotError("发现旧版扫描断点，无法确认原插件和规则。点击「扫描所选」从头重扫。"))
    dialog._start("restore")
    assert [c.args[0] for c in dialog._batch_submit.call_args_list] == ["restore"]
    assert "旧版扫描断点" in dialog._status.configure.call_args.kwargs["text"]
    assert dialog._scan.configure.call_args.kwargs["text"] == "扫描所选"
    assert dialog._scan.configure.call_args.kwargs["state"] == "normal"
    dialog._download.configure.assert_called_with(state="disabled")
