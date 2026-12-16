"""Native Tk checks for the actual Bot tab in the main window (offline)."""
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from tests.bot_fixtures import DEMO, enabled
from tests.test_gui_smoke import _build_gui_with_channels, _descendants, tk_window
from tgdl import gui, manual_queue_ui, miaomiao_bridge
from tgdl.miaomiao_batch import BatchResult
from tgdl.miaomiao_bot import Catalog, Folder, Item, Manifest
from tgdl.miaomiao_bridge import CatalogScope, LoginPin


def test_windows_empty_ttk_wraplength_is_a_default_distance():
    from unittest.mock import Mock

    from tgdl.miaomiao_ui import MiaomiaoDialog

    parent, label = Mock(), Mock()
    parent.winfo_width.return_value = 290
    label.cget.return_value = ""
    label.winfo_pixels.side_effect = int
    MiaomiaoDialog._wrap_labels(parent, label)
    label.winfo_pixels.assert_called_once_with(0)
    label.configure.assert_called_once_with(wraplength=290)


def test_bot_split_bounds_keep_the_shared_download_pane():
    place = gui._App._bot_split_position
    assert place(700, 640, 300, 160) == 540
    assert place(700, 180, 300, 160) == 300
    assert place(700, 460, 300, 160) == 460
    assert place(440, 400, 300, 160) == 280  # Do not force the outer window larger.


def test_runtime_log_floor_does_not_reserve_the_hidden_progress_table():
    app = object.__new__(gui._App)
    app.root = SimpleNamespace(tk=SimpleNamespace(splitlist=str.split), winfo_pixels=int)
    app.log_tabs = SimpleNamespace(pack_info=lambda: {"pady": "42 0"})
    app._log_tab_height = lambda: 36
    app._ui = SimpleNamespace(px=int, fonts={"base": SimpleNamespace(metrics=lambda _: 22)})
    app._active_log_widget = lambda: SimpleNamespace(winfo_viewable=lambda: False)
    # The omitted progress frame must not be queried for the active log tab.
    assert app._bot_log_minimum(object()) == 36 + 42 + 8 + 2 * 22 + 24


def test_progress_floor_uses_measured_chrome_and_a_complete_themed_row():
    app = object.__new__(gui._App)
    app.root = SimpleNamespace(tk=SimpleNamespace(splitlist=str.split), winfo_pixels=int)
    app.log_tabs = SimpleNamespace(pack_info=lambda: {"pady": 6},
                                   master=SimpleNamespace(winfo_height=lambda: 153))
    app.main_split = SimpleNamespace(winfo_height=lambda: 579, sashpos=lambda _: 424)
    app._log_tab_height = lambda: 30
    app._ui = SimpleNamespace(px=int)
    app._active_log_widget = lambda: None
    app.ttk = SimpleNamespace(Style=lambda _: SimpleNamespace(lookup=lambda *_: 29))
    app.progress_tree = SimpleNamespace(
        cget=lambda key: {"style": "", "height": 3}[key], winfo_pixels=int,
        winfo_reqheight=lambda: 112, winfo_viewable=lambda: True, winfo_height=lambda: 58,
        get_children=lambda: ("fixture",), bbox=lambda _: (2, 31, 330, 29),
    )
    progress = SimpleNamespace(winfo_reqheight=lambda: 156)
    # Use the measured 95px of pane chrome, 2px sash and row bottom of 60px.
    assert app._bot_log_minimum(progress) == 157


def _done(value):
    future = Future()
    future.set_result(value)
    return future


def _fits(widget, owner, *, requested_width=False):
    assert widget.winfo_viewable()
    x = widget.winfo_rootx() - owner.winfo_rootx()
    y = widget.winfo_rooty() - owner.winfo_rooty()
    bounds = (str(widget), x, y, widget.winfo_width(), widget.winfo_height(),
              owner.winfo_width(), owner.winfo_height())
    assert 0 <= x and x + widget.winfo_width() <= owner.winfo_width(), bounds
    assert 0 <= y and y + widget.winfo_height() <= owner.winfo_height(), bounds
    if requested_width:
        assert widget.winfo_width() >= widget.winfo_reqwidth()


def _reveal_canvas_band(dialog, widget, y, height, root):
    """Make the requested band genuinely visible, not merely mapped in Tk."""
    canvas = dialog._content_canvas

    def viewport_y():
        return widget.winfo_rooty() - canvas.winfo_rooty() + y

    view_height = canvas.winfo_height()
    assert view_height >= height, (view_height, height, dialog.window.winfo_height(),
                                   dialog._header.winfo_height(), dialog._footer.winfo_height())
    viewport_top = viewport_y()
    if not 0 <= viewport_top <= view_height - height:
        content_y = canvas.canvasy(0) + viewport_top
        total = int(canvas.itemcget(dialog._content_window, "height"))
        dialog._scroll_content("moveto", max(0, (content_y + (height - view_height) / 2) / total))
        root.update()
    assert 0 <= viewport_y() <= canvas.winfo_height() - height


def _reveal_tree_cell(dialog, tree, row, column, root):
    tree.see(row)
    root.update()
    box = tree.bbox(row, column)
    assert box, (row, tree.winfo_height(), dialog._content_canvas.winfo_height())
    x, y, width, height = box
    assert 0 <= y and y + height <= tree.winfo_height()
    _reveal_canvas_band(dialog, tree, y, height, root)
    canvas = dialog._content_canvas
    canvas_x = tree.winfo_rootx() - canvas.winfo_rootx() + x
    assert 0 <= canvas_x and canvas_x + width <= canvas.winfo_width()
    return box


def _assert_both_tables_scroll(dialog, root):
    canvas = dialog._content_canvas
    footer_y = dialog._footer.winfo_rooty()
    for tree, column in ((dialog._picker, "index"), (dialog._tree, "#0")):
        first, *_, last = tree.get_children()
        tree.yview_moveto(0)
        root.update()
        assert tree.yview()[1] < 1
        _reveal_tree_cell(dialog, tree, first, column, root)
        tree.yview_moveto(1)
        root.update()
        assert tree.yview()[0] > 0 and tree.yview()[1] == 1
        _reveal_tree_cell(dialog, tree, last, column, root)
        tree.yview_moveto(0)
        assert dialog._footer.winfo_rooty() == footer_y
    canvas.yview_moveto(0)
    root.update()


def _drag_main_sash_up(app, root):
    panes = app.main_split
    x, initial = panes.winfo_width() // 2, panes.sashpos(0)
    hit = next(y for y in range(max(0, initial - 2), initial + app._px(12))
               if str(panes.identify(x, y)) == "0")
    panes.event_generate("<ButtonPress-1>", x=x, y=hit)
    panes.event_generate("<B1-Motion>", x=x, y=hit - 28, state=0x100)
    panes.event_generate("<ButtonRelease-1>", x=x, y=hit - 28)
    root.update()
    assert panes.sashpos(0) <= initial - 15
    return panes.sashpos(0)


def _drag_between_lists(dialog, root):
    panes = dialog._panes
    x, before = panes.winfo_width() // 2, panes.sashpos(0)
    top, bottom, sash = dialog._embedded_pane_minima()
    last = panes.winfo_height() - bottom - sash
    target = min(last, before + 24)
    if target < before + 8:
        target = max(top, before - 24)
    assert abs(target - before) >= 8, (before, top, last)
    hit = next(y for y in range(max(0, before - 2), before + sash + 2)
               if str(panes.identify(x, y)) == "0")
    _reveal_canvas_band(dialog, panes, min(hit, hit + target - before),
                        abs(target - before) + 2, root)
    panes.event_generate("<ButtonPress-1>", x=x, y=hit)
    assert dialog._sash_dragging
    panes.event_generate("<B1-Motion>", x=x, y=hit + target - before, state=0x100)
    panes.event_generate("<ButtonRelease-1>", x=x, y=hit + target - before)
    root.update()
    assert not dialog._sash_dragging
    assert abs(panes.sashpos(0) - before) >= 8
    return dialog._batch_share


@pytest.mark.parametrize("dpi", [96, 144], ids=["100-percent", "150-percent"])
def test_bot_main_tab_fixed_footer_and_shared_download_pane(tk_window, monkeypatch, tmp_path, dpi):
    from tkinter import scrolledtext, TclError, ttk

    tk, root = tk_window
    root.tk.call("tk", "scaling", dpi / 72)
    root.geometry("1120x865+24+34")
    from traceback import format_exception

    errors = []
    root.report_callback_exception = lambda kind, error, tb: errors.append(
        "".join(format_exception(kind, error, tb)))
    monkeypatch.setattr(gui, "data_dir", lambda: tmp_path)
    monkeypatch.setattr(manual_queue_ui, "data_dir", lambda: tmp_path)
    prefs = enabled(tmp_path, "default", DEMO)
    account = ["default"]

    def prepare(app):
        app._closing = False
        app._selected_view_account = lambda: account[0]
        app._manual_account_blocked = lambda _account: False
        app._submit_miaomiao_trial = lambda *_args, **_kwargs: pytest.fail("unexpected Bot request")

    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch, prepare_app=prepare)
    previous = app.feature_tabs.select()
    ordinary_sash = _drag_main_sash_up(app, root)
    checked_lower_tabs = []
    real_log_minimum = app._bot_log_minimum

    def check_lower_switch(progress):
        checked_lower_tabs.append(app.log_tabs.select())
        return real_log_minimum(progress)

    monkeypatch.setattr(app, "_bot_log_minimum", check_lower_switch)
    app.feature_tabs.select(app._bot_page)
    root.update()
    d = app._miaomiao_dialog
    assert app._ui.scale == pytest.approx(dpi / 96, abs=0.03)
    assert d._batch and not d._form.winfo_manager()
    assert d._bot.get() == DEMO.username
    assert "本地已启用" in d._identity.cget("text")
    assert not d._summary.winfo_manager() and not d._target.winfo_manager()
    assert not errors

    global_labels = [w for w in _descendants(root)
                     if isinstance(w, ttk.Label) and str(w.cget("textvariable")) == str(app.progress_summary)]
    status, = global_labels
    app.progress_summary.set("正在下载 2 个文件，合计速度 2.00 MiB/s")
    app.log_tabs.select(app._progress_tab)
    root.update()
    assert status.winfo_viewable()
    assert [app.log_tabs.tab(tab, "text") for tab in app.log_tabs.tabs()] == [
        "下载进度", "运行日志", "下载记录"]
    queue_button = next(w for w in _descendants(app._progress_tab)
                        if isinstance(w, ttk.Button) and w.cget("text") == "下载待办…")
    assert queue_button.winfo_viewable() and queue_button.instate(("!disabled",))
    progress_row = app.progress_tree.insert("", "end", text="示例下载",
                                           values=("示例下载", "1 / 3 MiB", "1 MiB/s", "下载中"))

    for row in range(40):
        d._picker.insert("", "end", values=(row + 1, f"示例文件夹 {row + 1}", row + 1))
        d._tree.insert("", "end", values=(f"示例文件夹 {row + 1}", row + 100, "图片",
                                          f"20261216_{row+200}.jpg", "1.0 KiB"))
    d._set_summary("Bot 报告 40 条消息 · 去重后保留 40 个附件 · 已知大小 40.0 KiB")
    for geometry in ("1120x965", "900x680"):
        root.geometry(geometry)
        root.update()
        for widget in (d._load, d._scan_settings, d._plugin_button, d._stop, d._restore, d._scan, d._download):
            _fits(widget, d.window, requested_width=True)
        for widget in (d._status, status, app.log_tabs):
            _fits(widget, root)
        assert d._footer.winfo_rooty() + d._footer.winfo_height() <= app.log_tabs.winfo_rooty()
        _fits(queue_button, app._progress_tab, requested_width=True)
        progress_box = app.progress_tree.bbox(progress_row, "#0")
        print("Native pane geometry:", {
            "dpi": dpi, "window": root.geometry(), "parent": app.main_split.winfo_height(),
            "sash": app.main_split.sashpos(0), "bot": d.window.winfo_height(),
            "header": d._header.winfo_height(), "footer": d._footer.winfo_height(),
            "viewport": d._content_canvas.winfo_height(), "download_pane": app.log_tabs.winfo_height(),
            "lower_view": app.log_tabs.tab(app.log_tabs.select(), "text"), "download_data_row": progress_box,
            "download_tree": app.progress_tree.winfo_height(),
        })
        assert progress_box and progress_box[1] + progress_box[3] <= app.progress_tree.winfo_height()
        assert tuple(map(str, d._panes.panes())) == (str(d._tabs), str(d._media_panel))
        _assert_both_tables_scroll(d, root)
        _fits(d._download, d.window, requested_width=True)
        if geometry == "1120x965":
            dragged = _drag_between_lists(d, root)
            _assert_both_tables_scroll(d, root)

    def tab_widths():
        counts = [0, 0]
        for x in range(d._tabs.winfo_width()):
            try:
                index = d._tabs.index(f"@{x},8")
            except TclError:
                continue
            counts[index] += 1
        return tuple(counts)

    for page, log in ((app._runtime_tab, app.log), (app._downloads_tab, app.download_log),
                      (app._progress_tab, None)):
        checked_lower_tabs.clear()
        app.log_tabs.select(page)
        root.update()
        assert str(page) in checked_lower_tabs
        print("Native lower view:", {
            "tab": app.log_tabs.tab(page, "text"), "window": root.geometry(),
            "lower": app.log_tabs.winfo_height(),
            "visible_text": log.winfo_height() if log is not None else None,
            "bot_viewport": d._content_canvas.winfo_height(),
        })
        _fits(d._download, d.window, requested_width=True)
        if log is None:
            _fits(queue_button, app._progress_tab, requested_width=True)
        else:
            _fits(log, app.log_tabs)
            for text in ("放大查看", "跳转最新"):
                toolbar_button = next(w for w in _descendants(root)
                                      if isinstance(w, ttk.Button) and w.cget("text") == text)
                _fits(toolbar_button, root, requested_width=True)

    pane_y = app.log_tabs.winfo_rooty()
    d._tabs.select(0)
    root.update()
    w0, w1 = tab_widths()
    assert w0 == w1 > 0
    assert not d._download.winfo_manager()
    _fits(d._trial, d.window, requested_width=True)
    d._tabs.select(1)
    root.update()
    assert tab_widths() == (w0, w1)
    assert d._batch_share == dragged
    assert app.log_tabs.winfo_rooty() == pane_y
    _fits(d._download, d.window, requested_width=True)

    d._scan_settings.invoke()
    root.update()
    assert d._bot_entry.winfo_viewable() and d._word_entry.winfo_viewable()
    d._words.set("测试过滤,赞助")
    d._scan_settings.invoke()
    root.update()
    assert not d._form.winfo_manager()
    d._scan_settings.invoke()
    root.update()
    assert d._words.get() == "测试过滤,赞助" and d._bot.get() == DEMO.username
    assert prefs.selected() == DEMO.pin
    root.geometry("1120x865+24+34")
    root.update()
    app.feature_tabs.select(previous)
    root.update()
    assert not d.window.winfo_viewable()
    assert app.main_split.sashpos(0) == ordinary_sash
    app.feature_tabs.select(app._bot_page)
    root.update()
    assert app._miaomiao_dialog is d and d._words.get() == "测试过滤,赞助"

    account[0] = "0011223344556677"
    app._queue_bot_layout()  # Run during the new dialog's first idle layout.
    app._open_miaomiao_trial()
    root.update()
    changed = app._miaomiao_dialog
    assert changed is not d and not d.window.winfo_exists()
    assert not changed._form.winfo_manager() and not changed._bot.get()
    assert changed._load.instate(("disabled",)) and status.winfo_viewable()
    assert not errors


def test_bot_main_tab_keeps_scan_and_enqueue_actions_distinct(tk_window, monkeypatch, tmp_path):
    from tkinter import scrolledtext, ttk

    tk, root = tk_window
    root.geometry("1120x840")
    root.tk.call("tk", "scaling", 2.0)
    from traceback import format_exception

    errors = []
    root.report_callback_exception = lambda kind, error, tb: errors.append(
        "".join(format_exception(kind, error, tb)))
    monkeypatch.setattr(gui, "data_dir", lambda: tmp_path)
    monkeypatch.setattr(manual_queue_ui, "data_dir", lambda: tmp_path)
    enabled(tmp_path, "default", DEMO)
    folders = (Folder(1, "示例一", 1, 1), Folder(2, "示例二", 1, 1))
    initial_calls, batch_calls = [], []
    scanning, handing_off = Future(), Future()

    def prepare(app):
        app._closing = False
        app._selected_view_account = lambda: "default"
        app._manual_account_blocked = lambda _account: False
        app.client = SimpleNamespace(session=object(), _self_id=831)
        login = LoginPin(app, "default", app.client, None, app.client.session, 831)

        def listing(account, action, **opts):
            initial_calls.append((account, action))
            assert account == "default" and action == "folders" and opts["bot"] == DEMO.username
            return _done(CatalogScope(
                Catalog(777, folders, "示例资源 Bot"), account, 831, opts["bot"], opts["generation"],
                tmp_path / "example-output", login, DEMO.pin))
        app._submit_miaomiao_trial = listing

    def submit(_app, account, action, **opts):
        batch_calls.append((account, action, opts))
        assert account == "default"
        return {"scan": scanning, "download": handing_off}[action]

    monkeypatch.setattr(miaomiao_bridge, "submit_batch", submit)
    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch, prepare_app=prepare)
    app.feature_tabs.select(app._bot_page)
    root.update()
    d = app._miaomiao_dialog
    assert not initial_calls and not batch_calls
    d._load.invoke()
    root.update()
    assert initial_calls == [("default", "folders")]
    assert "示例资源 Bot" in d._account_header.cget("text")
    assert "本地已启用 · Bot ID：777" == d._identity.cget("text")
    d._folder_all.invoke()
    root.update()
    request = d._selection()
    assert request.selected == folders
    d._scan.invoke()
    assert d.busy and d._stop.instate(("!disabled",)) and d._download.instate(("disabled",))
    ordinary = Item(folders[0], 2001, None, 12, "photo", "example.jpg", 9001,
                    message_day="20261216", media_suffix=".jpg")
    archive = Item(folders[1], 2002, None, 16, "archive", "example.zip", 9002,
                   archive_suffix=".zip", message_day="20261216", media_suffix=".zip")
    first = Manifest(777, (ordinary,), 0, (folders[0],), 1)
    second = Manifest(777, (archive,), 0, (folders[1],), 1)
    partial = BatchResult(first, (first,), "default", 831, d._generation, folders, request.keywords,
                          "demo", plugin_pin=DEMO.pin)
    _cancel_timer_and_poll(d, scanning, request, "scan", checkpoints=[partial])
    root.update()
    assert len(d._tree.get_children()) == 1 and d._tree.selection() == ("0",)
    assert d._download.instate(("disabled",))
    _fits(d._download, d.window, requested_width=True)

    final = Manifest(777, (ordinary, archive), 0, folders, 2)
    scanning.set_result(BatchResult(
        final, (first, second), "default", 831, d._generation, folders, request.keywords, "demo", plugin_pin=DEMO.pin))
    _cancel_timer_and_poll(d, scanning, request, "scan")
    root.update()
    assert not d.busy and d._download.instate(("!disabled",))
    assert d._tree.selection() == ("0",)
    print("Native scan viewport:", {
        "window": root.geometry(), "parent": app.main_split.winfo_height(),
        "sash": app.main_split.sashpos(0), "bot": d.window.winfo_height(),
        "header": d._header.winfo_height(), "footer": d._footer.winfo_height(),
        "viewport": d._content_canvas.winfo_height(), "lower": app.log_tabs.winfo_height(),
        "lower_view": app.log_tabs.tab(app.log_tabs.select(), "text"),
    })
    x, y, w, h = _reveal_tree_cell(d, d._tree, "1", "#0", root)
    assert d._tree.identify_region(x + w // 2, y + h // 2) == "tree"
    d._tree.event_generate("<Button-1>", x=x + w // 2, y=y + h // 2)
    root.update()
    assert d._tree.selection() == ("0", "1") and d._marked_rows == {"0", "1"}
    assert "压缩包 1 个" in d._target.cget("text")
    assert "2 个" in d._download.cget("text")
    _fits(d._download, d.window, requested_width=True)
    d._download.invoke()
    assert d.busy and d._download.instate(("disabled",)) and d._stop.instate(("disabled",))
    handing_off.set_result(object())
    _cancel_timer_and_poll(d, handing_off, request, "download")
    root.update()
    assert [action for _account, action, _opts in batch_calls] == ["scan", "download"]
    assert [i.media_id for i in batch_calls[-1][2]["ticket"].selected_items] == [9001, 9002]
    assert "已加入 TGD 下载队列" in d._status.cget("text")
    assert d._download.instate(("disabled",))
    assert "保存至" in d._target.cget("text") and "压缩包" in d._target.cget("text")
    d._tabs.select(0)
    root.update()
    assert not d._batch and not d._target.cget("text") and not d._target.winfo_manager()
    assert not d._download.winfo_manager()
    _fits(d._trial, d.window, requested_width=True)
    assert [action for _account, action, _opts in batch_calls] == ["scan", "download"]
    assert not errors


def _cancel_timer_and_poll(dialog, future, request, action, checkpoints=None):
    dialog.window.after_cancel(dialog._timer)
    dialog._poll(future, [], action, (), request, checkpoints or [])
