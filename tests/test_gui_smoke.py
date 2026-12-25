"""Import-level smoke tests for the GUI module (no display required)."""

import gc
from types import SimpleNamespace

import pytest

from tgdl import gui


def test_gui_exposes_run_gui() -> None:
    assert callable(gui.run_gui)


def test_vertical_split_initial_position_keeps_both_panes_visible() -> None:
    assert gui._App._initial_split_position(760) == 395
    for height in (420, 500, 680, 900, 1200):
        position = gui._App._initial_split_position(height)
        assert position >= 180
        assert position <= height - 220


def test_silent_bar_supports_tqdm_surface() -> None:
    bar = gui._SilentBar(total=100, unit="B")
    # attribute assignment used by the core modules
    bar.total = 10
    bar.n = 5
    bar.update(1)
    bar.refresh()
    bar.set_postfix(peers=3, state="x")
    bar.close()
    with gui._SilentBar() as ctx:
        ctx.update(2)


def test_silence_progress_bars_patches_modules() -> None:
    gui._silence_progress_bars()
    from tgdl import downloader, http_fetch, torrent_fetch

    assert downloader.tqdm is gui._SilentBar
    assert http_fetch.tqdm is gui._SilentBar
    assert torrent_fetch.tqdm is gui._SilentBar


def test_batch_and_download_settings_are_separate_tabs():
    def widgets():
        created = []
        def make(*args, **kwargs):
            created.append(kwargs)
            return SimpleNamespace(grid=lambda **kw: None, pack=lambda **kw: None,
                                   columnconfigure=lambda *a, **kw: None,
                                   bind=lambda *a, **kw: None)
        return SimpleNamespace(Frame=make, Label=make, Checkbutton=make, Entry=make, Button=make), created

    app = object.__new__(gui._App)
    app.root = object()
    for name in ("type_photo", "type_video", "type_anim", "dl_limit", "media_concurrency_var",
                 "media_retries_var", "chunk_concurrency_var", "media_speed_kib_var",
                 "monitor_auto_throttle_var", "realtime_extra_slots_var", "skip_link_previews_var"):
        setattr(app, name, object())
    app.ttk, batch = widgets()
    app._build_download_tab()
    assert any(w.get("command") == app.on_download for w in batch)
    assert {w.get("variable") or w.get("textvariable") for w in batch} - {None} == {
        app.type_photo, app.type_video, app.type_anim, app.dl_limit,
    }
    assert not any("启动定时" in w.get("text", "") for w in batch)
    assert not hasattr(app, "on_toggle_auto")

    app.ttk, settings = widgets()
    app._build_download_settings_tab()
    assert any(w.get("text") == "跳过链接预览媒体" and w.get("variable") is app.skip_link_previews_var
               and w.get("command") == app._save_link_preview_filter for w in settings)
    assert any(w.get("command") == app._apply_media_settings for w in settings)
    assert any(w.get("command") == app._open_tdln_settings for w in settings)
    assert any(w.get("variable") is app.monitor_auto_throttle_var
               and "自动降速" in w.get("text", "") for w in settings)
    assert {w.get("textvariable") for w in settings} - {None} == {
        app.media_concurrency_var, app.media_retries_var,
        app.media_speed_kib_var, app.realtime_extra_slots_var,
    }
    assert any("普通/未知16，已核实会员32" in w.get("text", "") for w in settings)
    assert not any("单文件分块并发" in w.get("text", "") for w in settings)


def test_split_prefers_full_log_height_when_space_is_available():
    split = gui._App._initial_split_position
    # A roomy window allocates about the natural 15-line log pane, not half.
    assert split(1000, main_height=405, log_height=365) == 630
    # A smaller window preserves the main controls before enlarging logs.
    assert split(685, main_height=405, log_height=365) == 405
    assert split(540, main_height=405, log_height=365) == 320


def _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch, *, prepare_app=None):
    monkeypatch.setattr(gui, "load_sidebar_state", lambda: (True, None))
    app = object.__new__(gui._App)
    app.root, app.tk, app.ttk, app.scrolledtext = root, tk, ttk, scrolledtext
    app.creds_available = True
    app._refresh_main_account_choices = lambda: None
    app._refresh_log_accounts = lambda: None
    app._monitor_refresh = lambda: None
    for name in ("download_dir_var", "manual_var", "status_var", "log_account_filter",
                 "g_limit", "dl_limit", "media_concurrency_var", "media_retries_var",
                 "chunk_concurrency_var", "media_speed_kib_var", "realtime_extra_slots_var",
                 "p_limit"):
        setattr(app, name, tk.StringVar(root))
    for name in ("type_photo", "type_video", "type_anim", "skip_link_previews_var", "p_no_previews",
                 "p_no_bt", "p_dry", "p_catalog_only", "monitor_auto_throttle_var"):
        setattr(app, name, tk.BooleanVar(root))
    if prepare_app is not None:
        prepare_app(app)
    app._build_ui()
    root.update()
    for i in range(30):
        app.tree.insert("", "end", values=(i, "channel", f"Channel {i}"))
    root.update()
    return app


def _tk_root():
    tk = pytest.importorskip("tkinter")
    try:
        return tk, tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")


@pytest.fixture
def tk_window():
    tk, root = _tk_root()
    original_scaling = root.tk.call("tk", "scaling")
    try:
        yield tk, root
    finally:
        try:
            # Windows Tk can retain display scaling between interpreters.
            # Do not let a synthetic DPI affect another test's own window.
            try:
                root.tk.call("tk", "scaling", original_scaling)
            finally:
                root.destroy()
        finally:
            # Callback cycles can hold Tk variables after destroy. Collect on
            # the Tcl owner thread, not in some later download worker.
            gc.collect()


def _settle(root, seconds=0.8):
    import time
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        root.update()
        time.sleep(0.05)


def test_main_window_bot_tab_imports_rules_and_follows_the_account(monkeypatch, tmp_path, tk_window):
    from tkinter import scrolledtext, ttk

    from tests.bot_fixtures import DEMO
    from tgdl import bot_page, bot_session, manual_queue_ui, ui_theme
    from tgdl.bot_state import BotState
    from tgdl.bot_scan import Catalog, Folder

    tk, root = tk_window
    root.geometry("1180x860")
    callback_errors = []
    root.report_callback_exception = lambda _type, error, _trace: callback_errors.append(error)
    for module in (gui, manual_queue_ui, bot_page, bot_session):
        monkeypatch.setattr(module, "data_dir", lambda: tmp_path)
    account = ["default"]

    def prepare_app(app):
        app._closing = False
        app._selected_view_account = lambda: account[0]
        app._manual_account_blocked = lambda _account: False

    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch, prepare_app=prepare_app)
    theme = app._ui
    previous_tab = app.feature_tabs.select()
    assert previous_tab != str(app._bot_page) and getattr(app, "_bot_view", None) is None  # Built on first visit.

    def enter_bot():
        app.feature_tabs.select(previous_tab)
        root.update()
        app.feature_tabs.select(app._bot_page)
        root.update()
        assert not callback_errors, [str(error) for error in callback_errors]
        return app._bot_view

    view = enter_bot()
    assert view.winfo_viewable() and ui_theme.theme_of(view) is theme
    assert view.empty_title.cget("text") == "先导入 Bot 规则文件" and view.empty_primary.winfo_viewable()
    source = tmp_path / "picked.json"
    source.write_bytes(DEMO.raw)
    monkeypatch.setattr(bot_page.filedialog, "askopenfilename", lambda **_: str(source))
    monkeypatch.setattr(bot_page.messagebox, "askyesno", lambda *_, **__: True)
    view.empty_primary.invoke()
    root.update()
    assert not callback_errors, [str(error) for error in callback_errors]
    assert view.title.cget("text") == "示例" and view.empty_primary.cget("text") == "读取目录"
    assert (tmp_path / "bots/777.json").read_bytes() == DEMO.raw

    # A saved folder list shows at once, without contacting the Bot.
    BotState(tmp_path, "default", 777).save_catalog(
        321, Catalog(777, (Folder(1, "城市夜景", 2, 1), Folder(2, "海边旅行", 3, 1))), "2026-12-17 14:02")
    app.feature_tabs.select(previous_tab)
    _settle(root, 0.3)
    shared = app.main_split.sashpos(0)
    app.feature_tabs.select(app._bot_page)
    view.reload()
    _settle(root, 0.3)
    assert view.main.winfo_viewable() and view.folders.get_children() == ("1:1", "1:2")
    assert app.main_split.sashpos(0) >= shared  # Tables may ask for more room, never less.
    assert view.folders.item("1:1", "values")[1] == "未扫描"
    view._tick_folders(True)
    root.update()
    assert view.secondary.cget("text") == "扫描 2 个" and str(view.primary.cget("state")) == "disabled"
    assert "Bot\\示例\\<文件夹名>\\" in view.path_hint.cget("text")

    view.settings_button.invoke()
    root.update()
    dialog = next(w for w in root.winfo_children() if isinstance(w, tk.Toplevel) and w.title() == "Bot 设置")
    assert dialog.winfo_viewable() and ui_theme.theme_of(dialog) is theme
    dialog.destroy()
    root.update()

    assert enter_bot() is view  # The same page; only the account it follows can change.
    account[0] = "aabbccddeeff0011"
    assert enter_bot() is view and view.account == "aabbccddeeff0011"
    assert view.empty_title.cget("text") == "读取 Bot 目录" and not view.checked


@pytest.mark.parametrize("scale", [1.0, 1.5], ids=["100-percent", "150-percent"])
def test_download_pending_entry_centers_dialog_on_moved_main_window(
        monkeypatch, tmp_path, tk_window, scale):
    import asyncio
    from concurrent.futures import Future
    from tkinter import scrolledtext, ttk

    from tgdl import manual_queue_ui

    tk, root = tk_window
    root.tk.call("tk", "scaling", scale * 96 / 72)
    root.geometry("920x700+150+95")
    callback_errors = []
    root.report_callback_exception = lambda _type, error, _trace: callback_errors.append(error)
    monkeypatch.setattr(manual_queue_ui, "data_dir", lambda: tmp_path)

    def run_queue_read(coro, _button, *, error_owner):
        assert error_owner == "default"
        future = Future()
        future.set_result(asyncio.run(coro))
        return future

    def prepare_app(app):
        app._closing = False
        app._selected_view_account = lambda: "default"
        app._run_task = run_queue_read
        app._schedule_queued_downloads = lambda *_: pytest.fail("opening should only read the queue")

    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch,
                                   prepare_app=prepare_app)
    assert app._ui.scale == pytest.approx(scale, abs=0.03)
    # Give the real progress toolbar room at both DPIs; this case is about
    # the popup location, not the controller toolbar's narrow overflow.
    app._set_sidebar_visible(False)
    app.log_tabs.select(app._progress_tab)
    root.update()
    descendants = list(app._progress_tab.winfo_children())
    for child in descendants:
        descendants.extend(child.winfo_children())
    launch = next(w for w in descendants
                  if isinstance(w, ttk.Button) and w.cget("text") == "下载待办…")
    assert launch.winfo_viewable()

    placements = []
    real_toplevel = tk.Toplevel

    class ObservedToplevel(real_toplevel):
        def geometry(self, coordinates=None):
            if coordinates is not None:
                placements.append((self, coordinates, bool(self.winfo_ismapped())))
            return super().geometry(coordinates)

    monkeypatch.setattr(tk, "Toplevel", ObservedToplevel)

    def open_at_parent_center():
        assert root.winfo_rootx() > 0 and root.winfo_rooty() > 0
        launch.invoke()
        root.update()
        assert not callback_errors, [str(error) for error in callback_errors]
        win = app._queue_window
        assert win.title() == "下载待办" and win.winfo_viewable()
        left = root.winfo_rootx() + (root.winfo_width() - win.winfo_reqwidth()) // 2
        top = root.winfo_rooty() + (root.winfo_height() - win.winfo_reqheight()) // 2
        assert placements == [(win, f"+{left}+{top}", False)]
        # Decorations offset the client rectangle after mapping.
        assert abs(win.winfo_rootx() - left) <= 14 * scale
        assert abs(win.winfo_rooty() - top) <= 34 * scale
        return win, left, top

    first, x, y = open_at_parent_center()
    launch.invoke()
    root.update()
    assert app._queue_window is first
    assert len(placements) == 1   # Don't snap an already open dialog back.
    first.destroy()
    placements.clear()
    root.geometry("920x700+234+140")
    root.update()
    second, other_x, other_y = open_at_parent_center()
    assert second is not first and other_x > x and other_y > y


@pytest.mark.parametrize("scale", [1.0, 1.5], ids=["100-percent", "150-percent"])
@pytest.mark.parametrize("popup", ["bot-settings", "retry-list", "login-prompt"])
def test_popups_center_before_mapping_on_moved_main_window(
        monkeypatch, tmp_path, tk_window, scale, popup):
    from tkinter import ttk

    from tgdl import ui_theme

    tk, root = tk_window
    root.tk.call("tk", "scaling", scale * 96 / 72)
    root.geometry("920x700+150+95")
    app = object.__new__(gui._App)
    app.root, app.tk, app.ttk = root, tk, ttk
    app._ui = ui_theme.ensure_theme(root)
    assert app._ui.scale == pytest.approx(scale, abs=0.03)
    callback_errors = []
    root.report_callback_exception = lambda _type, error, _trace: callback_errors.append(error)

    if popup == "bot-settings":
        from tests.bot_fixtures import DEMO
        from tgdl import bot_page
        from tgdl.bot_store import BotStore

        monkeypatch.setattr(bot_page, "data_dir", lambda: tmp_path)
        BotStore(tmp_path).install(DEMO)
        view = bot_page.BotPage(root, app, "default")
        view.pack(fill="both", expand=True)
        launch, title = view.open_settings, "Bot 设置"
    elif popup == "retry-list":
        item = SimpleNamespace(peer_id=123, message_id=456, title="示例频道", base="sample.jpg")
        fake_history = SimpleNamespace(
            stopped_media_downloads=lambda: [item],
            monitor_file_holds=lambda _keys: {},
            server_deferral_stops=lambda _keys: {},
            close=lambda: None,
        )
        monkeypatch.setattr(gui, "DownloadHistory", lambda **_options: fake_history)
        launch, title = app._open_stopped_downloads, "重试列表"
    else:
        def launch():
            app._show_login_prompt("Telegram 两步验证密码", True, lambda _value: None)

        title = "Telegram"

    root.update()
    placements = []
    real_toplevel = tk.Toplevel

    class ObservedToplevel(real_toplevel):
        def geometry(self, coordinates=None):
            if coordinates is not None:
                placements.append((self, coordinates, self.state(), bool(self.winfo_ismapped())))
            return super().geometry(coordinates)

    monkeypatch.setattr(tk, "Toplevel", ObservedToplevel)

    def open_and_close_at_parent_center():
        launch()
        root.update()
        assert not callback_errors, [str(error) for error in callback_errors]
        win = next(w for w in root.winfo_children()
                   if isinstance(w, ObservedToplevel) and w.title() == title)
        assert win.winfo_viewable()
        left = root.winfo_rootx() + (root.winfo_width() - win.winfo_reqwidth()) // 2
        top = root.winfo_rooty() + (root.winfo_height() - win.winfo_reqheight()) // 2
        assert placements == [(win, f"+{left}+{top}", "withdrawn", False)]
        assert abs(win.winfo_rootx() - left) <= 14 * scale
        assert abs(win.winfo_rooty() - top) <= 34 * scale
        win.destroy()
        placements.clear()
        return left, top

    left, top = open_and_close_at_parent_center()
    root.geometry("920x700+234+140")
    root.update()
    other_left, other_top = open_and_close_at_parent_center()
    assert other_left > left and other_top > top


def test_channel_sidebar_uses_full_height_and_layout_is_stable_across_tabs(tk_window, monkeypatch):
    tk, root = tk_window
    from tkinter import scrolledtext, ttk

    root.geometry("1100x900")
    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch)
    _settle(root)
    # The list fills the sidebar instead of being capped at a few rows.
    first, last = app.tree.yview()
    assert round((last - first) * 30) > 10
    assert app.tree["displaycolumns"] == ("name", "kind")
    app.tree.yview_moveto(1)
    assert app.tree.yview()[1] == 1

    def layout():
        return (app.tree.winfo_height(), app.feature_tabs.winfo_y(),
                app.feature_tabs.winfo_height(), app.main_split.sashpos(0),
                app.body_split.sashpos(0))

    panes = [app.main_split.nametowidget(name) for name in app.main_split.panes()]
    for height in (900, 620):
        root.geometry(f"1100x{height}")
        _settle(root, 0.3)
        before = layout()
        for page in app.feature_tabs.tabs():
            app.feature_tabs.select(page)
            root.update()
            assert layout() == before
        assert app.feature_tabs.winfo_viewable()
        assert panes[1].winfo_height() > 0


def test_compact_window_scrolls_tab_contents_and_reveals_focused_controls(tk_window, monkeypatch):
    tk, root = tk_window
    from tkinter import scrolledtext, ttk

    root.minsize(790, 620)
    root.geometry("790x620+20+20")
    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch)
    _settle(root)
    tab = app.feature_tabs.nametowidget(app.feature_tabs.select())
    canvas = next(widget for widget in tab.winfo_children() if isinstance(widget, tk.Canvas))
    # Wide monitor rows scroll sideways instead of squeezing the name column.
    assert app.monitor_tree.xview()[1] < 1
    app.monitor_tree.xview_moveto(1)
    assert app.monitor_tree.xview()[1] == 1
    button = app.monitor_button
    # A focused button's ancestors also receive FocusIn; do not try to
    # scroll the entire page into view when only the button received focus.
    app._main_account_selector.focus_force()
    root.update()
    canvas.yview_moveto(0)
    root.update()
    origin = canvas.canvasy(0)
    button.focus_force()
    root.update()
    assert root.focus_get() is button
    assert canvas.canvasy(0) == origin

    app._main_account_selector.focus_force()
    root.update()
    canvas.yview_moveto(1)
    root.update()
    button.focus_force()
    root.update()
    button_top = button.winfo_rooty() - canvas.winfo_rooty()
    assert 0 <= button_top
    assert button_top + button.winfo_height() <= canvas.winfo_height()

    compact_height = canvas.winfo_height()
    root.geometry("1100x900+20+20")
    _settle(root, 0.3)
    assert canvas.winfo_height() > compact_height

    # A 900 px window is not a promise of enough space: font metrics and
    # display scaling affect both the monitor form and the log pane.
    content, = canvas.winfo_children()
    if canvas.winfo_height() < content.winfo_reqheight():
        first, last = canvas.yview()
        assert last - first < 1
        # Growing the window by just the missing pixels can grow only the
        # logs. Budget for their natural height and the measured chrome.
        logs = app.log_tabs.master
        chrome = root.winfo_height() - canvas.winfo_height() - logs.winfo_height()
        height = (chrome + content.winfo_reqheight()
                  + max(logs.winfo_height(), logs.winfo_reqheight()) + app._px(24))
        # Tk can otherwise cap the test window at the runner's desktop size.
        max_width, max_height = root.maxsize()
        root.maxsize(max(max_width, 1100), max(max_height, height))
        root.geometry(f"1100x{height}+20+20")
        _settle(root, 0.3)
    assert canvas.winfo_height() >= content.winfo_reqheight()
    assert canvas.yview() == (0.0, 1.0)


def test_collapsed_sidebar_blocks_actions_on_the_hidden_selection(tk_window, monkeypatch):
    tk, root = tk_window
    from tkinter import scrolledtext, ttk

    root.geometry("1100x900")
    app = _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch)
    _settle(root)
    notices = []
    app.messagebox = SimpleNamespace(showinfo=lambda *a, **kw: notices.append(a),
                                     showwarning=lambda *a, **kw: notices.append(a))
    width = app.body_split.sashpos(0)
    app.tree.selection_set(app.tree.get_children()[0])
    app._toggle_sidebar()
    root.update()
    assert len(app.body_split.panes()) == 1
    assert app._monitor_add_button.instate(["disabled"])
    assert app._monitor_add_hint.winfo_manager() == "pack"
    assert app._open_monitor_dialog(editing=False) is None
    assert notices and notices[-1][0] == "频道列表已收起"
    assert app._sidebar_layout()[0] is False

    app._toggle_sidebar()
    _settle(root, 0.3)
    assert len(app.body_split.panes()) == 2
    assert not app._monitor_add_button.instate(["disabled"])
    assert app._monitor_add_hint.winfo_manager() == ""
    assert abs(app.body_split.sashpos(0) - width) <= 2
    assert not app._channel_list_hidden()


def test_window_resize_reserves_room_for_the_progress_tab():
    app = object.__new__(gui._App)
    changes = []
    sash = [500]
    app.main_split = SimpleNamespace(
        winfo_exists=lambda: True,
        winfo_height=lambda: 590,
        sashpos=lambda _index, *position: changes.extend(position) if position else sash[0],
    )
    progress = SimpleNamespace(winfo_reqheight=lambda: 101)
    toolbar = SimpleNamespace(winfo_reqheight=lambda: 32)
    app._reserve_log_space(progress, toolbar)
    assert changes == [445]
    sash[0] = 320
    app._reserve_log_space(progress, toolbar)
    assert changes == [445]  # An already-visible log keeps the user's sash.


def _monitor_app(root, tk, ttk):
    app = object.__new__(gui._App)
    app.root, app.tk, app.ttk = root, tk, ttk
    app._closing = False
    app._monitored = []
    app._monitor_refresh = lambda: None
    app.messagebox = SimpleNamespace(showwarning=lambda *a, **kw: None,
                                     showinfo=lambda *a, **kw: None)
    app._build_monitor_tab(root).pack(fill="both", expand=True)
    app.tree = SimpleNamespace(selection=lambda: ())
    app._selected_target = lambda: "@channel"
    return app


def _descendants(widget):
    for child in widget.winfo_children():
        yield child
        yield from _descendants(child)


def test_monitor_table_keeps_all_values_but_shows_the_useful_columns(tk_window):
    tk, root = tk_window
    from tkinter import ttk

    app = _monitor_app(root, tk, ttk)
    tree = app.monitor_tree
    assert int(tree.cget("height")) == 5
    assert len(tree["columns"]) == 10
    assert tree["displaycolumns"] == ("name", "enabled", "next", "mode", "types",
                                      "minutes", "direction")
    assert tree.cget("yscrollcommand") and tree.cget("xscrollcommand")
    assert app.monitor_button.cget("style") == "Accent.TButton"


def test_monitor_dialog_edits_the_shared_form_and_restores_it_on_cancel(tk_window):
    tk, root = tk_window
    from tkinter import ttk

    app = _monitor_app(root, tk, ttk)
    saved = []
    app._monitor_add = lambda: saved.append(app.monitor_minutes_var.get()) or True

    win = app._open_monitor_dialog(editing=False)
    root.update()
    direction = next(w for w in _descendants(win) if isinstance(w, ttk.Combobox)
                     and str(w.cget("textvariable")) == str(app.monitor_direction_var))
    minutes = next(w for w in _descendants(win) if isinstance(w, ttk.Entry)
                   and not isinstance(w, ttk.Combobox)
                   and str(w.cget("textvariable")) == str(app.monitor_minutes_var))
    assert str(direction.cget("state")) == "readonly"
    app.monitor_mode_var.set(gui.MONITOR_MODE_LABELS[gui.REALTIME])
    assert str(direction.cget("state")) == "disabled"
    assert str(minutes.cget("state")) == "disabled"
    app.monitor_comments.set(True)
    assert str(direction.cget("state")) == "readonly"
    app.monitor_minutes_var.set("30")

    def press(window, text):
        next(w for w in _descendants(window) if isinstance(w, ttk.Button)
             and w.cget("text") == text).invoke()
        root.update()

    press(win, "取消")
    assert not win.winfo_exists()
    assert app.monitor_minutes_var.get() == "15"
    assert app.monitor_mode_var.get() == gui.MONITOR_MODE_LABELS[gui.SCHEDULED]
    assert app.monitor_comments.get() is False

    win = app._open_monitor_dialog(editing=False)
    app.monitor_minutes_var.set("45")
    press(win, "保存")
    assert saved == ["45"]
    assert not win.winfo_exists()
    assert app.monitor_minutes_var.get() == "45"
    # Traces from closed dialogs must not touch destroyed widgets.
    app.monitor_mode_var.set(gui.MONITOR_MODE_LABELS[gui.REALTIME])


def test_realtime_row_shows_comment_scan_direction_only_when_comments_enabled():
    from tests.test_accounts_gui_consistency import FakeTree

    app = object.__new__(gui._App)
    app.monitor_tree = FakeTree()
    app._refresh_monitor_button = lambda: None
    app._selected_view_account = lambda: "secondary"
    app._visible_monitor_next = dict
    app._visible_monitor_running = lambda: True
    live = {"target": "@channel", "mode": gui.REALTIME, "direction": "oldest",
            "enabled": True, "minutes": 5}
    app._visible_monitors = lambda: [live]
    app._monitor_refresh()
    assert app.monitor_tree.rows["0"][6] == "-"
    live["include_comments"] = True
    app._monitor_refresh()
    assert app.monitor_tree.rows["0"][6] == "旧→新"
    live["direction"] = "newest"
    app._monitor_refresh()
    assert app.monitor_tree.rows["0"][6] == "新→旧"


def test_settings_dialog_is_positioned_before_showing_on_its_parent():
    app = object.__new__(gui._App)
    app.root = SimpleNamespace(
        winfo_rootx=lambda: 300, winfo_rooty=lambda: 180,
        winfo_width=lambda: 1000, winfo_height=lambda: 800,
    )
    calls = []
    window = SimpleNamespace(
        update_idletasks=lambda: calls.append("measure"),
        winfo_reqwidth=lambda: 440, winfo_reqheight=lambda: 340,
        geometry=lambda coordinates: calls.append(coordinates),
        deiconify=lambda: calls.append("show"),
    )
    app._show_centered_settings(window)
    assert calls == ["measure", "+580+410", "show"]


def test_startup_cleanup_waits_for_main_window_and_runs_off_tk(monkeypatch):
    import threading
    from pathlib import Path
    from tgdl.temp_cleanup import CleanupResult

    app = object.__new__(gui._App)
    app.root = object()
    app._closing = False
    app._startup_cache_started = False
    account_ids = ("default", "second", "same-as-second")
    app._account_registry = SimpleNamespace(
        accounts=lambda: [SimpleNamespace(id=aid) for aid in account_ids],
        env_path=Path,
    )
    app._cleanup_path = lambda raw: Path(raw) if raw else None
    app._log_account = lambda *_: None
    monkeypatch.setattr(gui, "read_env_values", lambda path: {
        "temp_download_dir": "",
        "download_dir": "one" if path == Path("default") else "two",
    })
    main_thread = threading.get_ident()
    worker_done = threading.Event()
    calls = []

    def detect(ssd, downloads, *, include_old_layout):
        calls.append((threading.get_ident(), ssd, downloads, include_old_layout))
        if downloads == Path("two"):
            worker_done.set()
        return CleanupResult()

    monkeypatch.setattr(gui, "inspect_cleanup", detect)
    app._on_startup_cache_map(SimpleNamespace(widget=object()))
    assert not calls
    app._on_startup_cache_map(SimpleNamespace(widget=app.root))
    app._on_startup_cache_map(SimpleNamespace(widget=app.root))
    assert worker_done.wait(2)
    assert len(calls) == 2
    assert all(identity != main_thread and ssd is None and not include_old_layout
               for identity, ssd, _, include_old_layout in calls)


def test_mapped_window_remains_responsive_during_slow_cleanup(tk_window):
    import threading

    _, root = tk_window

    entered, release, done = threading.Event(), threading.Event(), threading.Event()
    try:
        root.withdraw()
        app = object.__new__(gui._App)
        app.root = root
        app._closing = False
        app._startup_cache_started = False

        def slow_cleanup():
            entered.set()
            release.wait(5)
            done.set()

        app._startup_cache_cleanup = slow_cleanup
        root.bind("<Map>", app._on_startup_cache_map, add="+")
        root.update()
        assert not entered.is_set()
        root.deiconify()
        root.update()
        assert entered.wait(2)
        ticks = []
        root.after(0, lambda: ticks.append(root.winfo_viewable()))
        root.update()
        assert ticks == [1] and not done.is_set()
    finally:
        release.set()
        if entered.is_set():
            assert done.wait(2)
