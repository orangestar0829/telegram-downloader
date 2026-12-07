"""Import-level smoke tests for the GUI module (no display required)."""

from tgdl import gui
from types import SimpleNamespace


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
                                   columnconfigure=lambda *a, **kw: None)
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
        app.chunk_concurrency_var, app.media_speed_kib_var, app.realtime_extra_slots_var,
    }


def test_split_prefers_full_log_height_when_space_is_available():
    split = gui._App._initial_split_position
    # A roomy window allocates about the natural 15-line log pane, not half.
    assert split(1000, main_height=405, log_height=365) == 630
    # A smaller window preserves the main controls before enlarging logs.
    assert split(685, main_height=405, log_height=365) == 405
    assert split(540, main_height=405, log_height=365) == 320


def _build_gui_with_channels(root, tk, ttk, scrolledtext):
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
    app._build_ui()
    root.update()
    for i in range(30):
        app.tree.insert("", "end", values=(i, "channel", f"Channel {i}"))
    root.update()
    return app


def test_group_list_scrolls_and_keeps_its_height_when_switching_tabs():
    import pytest
    tk = pytest.importorskip("tkinter")
    from tkinter import scrolledtext, ttk
    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")

    try:
        root.geometry("1100x900")
        app = _build_gui_with_channels(root, tk, ttk, scrolledtext)
        assert int(app.tree.cget("height")) == 10
        assert 0 < app.tree.yview()[1] <= 10 / 30
        # The CI display may shrink the whole window; give the upper pane
        # sufficient room explicitly to check the list's ten-row cap.
        panes = [app.main_split.nametowidget(name) for name in app.main_split.panes()]
        initial_sash = app.main_split.sashpos(0)
        app.main_split.sashpos(0, panes[0].winfo_reqheight() + 15)
        root.update()
        visible = round(app.tree.yview()[1] * 30)
        assert 1 <= visible <= 10
        # Some Windows runners clamp the requested window to the display.
        # If the widget received its ten-row request, verify all ten fit.
        if app.tree.winfo_height() >= app.tree.winfo_reqheight():
            assert visible == 10
        app.tree.yview_moveto(1)
        assert app.tree.yview()[1] == 1
        app.main_split.sashpos(0, initial_sash)
        root.update()

        def layout():
            return (app.tree.winfo_height(), app.feature_tabs.winfo_y(),
                    app.feature_tabs.winfo_height(), app.main_split.sashpos(0))

        for height in (900, 620):
            root.geometry(f"1100x{height}")
            root.update()
            before = layout()
            for page in app.feature_tabs.tabs():
                app.feature_tabs.select(page)
                root.update()
                assert layout() == before
            assert app.feature_tabs.winfo_viewable()
            assert panes[1].winfo_height() > 0
    finally:
        root.destroy()



def test_compact_window_preserves_channel_rows_and_scrolls_tab_contents():
    import pytest
    tk = pytest.importorskip("tkinter")
    from tkinter import scrolledtext, ttk
    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")

    try:
        root.minsize(790, 620)
        root.geometry("790x620+20+20")
        app = _build_gui_with_channels(root, tk, ttk, scrolledtext)
        assert int(app.tree.cget("height")) == 10
        assert 0 < app.tree.yview()[1] <= 10 / 30
        app.tree.yview_moveto(1)
        assert app.tree.yview()[1] == 1
        tab = app.feature_tabs.nametowidget(app.feature_tabs.select())
        canvas = next(widget for widget in tab.winfo_children() if isinstance(widget, tk.Canvas))
        assert canvas.yview()[1] < 1
        assert app.monitor_tree.xview()[1] < 1
        app.monitor_tree.xview_moveto(1)
        assert app.monitor_tree.xview()[1] == 1
        canvas.yview_moveto(1)
        root.update()
        assert canvas.yview()[1] == 1
        canvas.yview_moveto(0)
        button = app.monitor_button
        button.event_generate("<FocusIn>")
        root.update()
        button_top = button.winfo_rooty() - canvas.winfo_rooty()
        assert 0 <= button_top
        assert button_top + button.winfo_height() <= canvas.winfo_height()

        compact_height = canvas.winfo_height()
        root.geometry("1100x900+20+20")
        root.update()
        assert canvas.winfo_height() > compact_height
        content_height = int(canvas.cget("height"))
        if canvas.winfo_height() >= content_height:
            assert canvas.yview() == (0, 1)
        else:
            # Larger fonts can still need scrolling at 900 px. Growing the
            # window must reveal more content, not retain the compact viewport.
            first, last = canvas.yview()
            assert last - first > compact_height / content_height
        root.geometry("790x620+20+20")
        root.update()
        assert 0 < app.tree.yview()[1] - app.tree.yview()[0] <= 10 / 30
    finally:
        root.destroy()


def test_window_resize_reserves_room_for_active_downloads_and_logs():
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
    assert changes == [361]
    sash[0] = 320
    app._reserve_log_space(progress, toolbar)
    assert changes == [361]  # An already-visible log keeps the user's sash.


def test_monitor_table_requests_five_rows_and_uses_vertical_scrollbar():
    resources = {"bars": {}, "comboboxes": []}

    class Var:
        def __init__(self, *, value):
            self.value = value
            self.traces = []

        def get(self):
            return self.value

        def set(self, value):
            self.value = value
            for callback in self.traces:
                callback()

        def trace_add(self, _, callback):
            self.traces.append(callback)

    def widget(*args, **kwargs):
        return SimpleNamespace(pack=lambda **kw: None, columnconfigure=lambda *_a, **_kw: None)

    def combobox(*args, **kwargs):
        resources["comboboxes"].append(kwargs)
        return SimpleNamespace(pack=lambda **kw: None, configure=lambda **kw: kwargs.update(kw))

    def entry(*args, **kwargs):
        return SimpleNamespace(pack=lambda **kw: None, configure=lambda **kw: None)

    def tree(*args, **kwargs):
        resources["tree_options"] = kwargs
        return SimpleNamespace(
            grid=lambda **kw: resources.update(tree_grid=kw),
            configure=lambda **kw: resources.update(scroll_config=kw),
            bind=lambda *_: None,
            heading=lambda *_a, **_kw: None,
            column=lambda *_a, **_kw: None,
            yview=lambda *_: None,
            xview=lambda *_: None,
        )

    def scrollbar(*args, **kwargs):
        resources["bars"][kwargs["orient"]] = kwargs
        return SimpleNamespace(grid=lambda **_kw: None, set=lambda *_: None)

    app = object.__new__(gui._App)
    app.root = object()
    app.tk = SimpleNamespace(StringVar=Var, BooleanVar=Var)
    app.ttk = SimpleNamespace(
        Frame=widget, Label=widget, Entry=entry, Combobox=combobox, Checkbutton=widget,
        Button=widget, Treeview=tree, Scrollbar=scrollbar,
    )
    app._monitor_refresh = lambda: None
    app._build_monitor_tab()
    assert resources["tree_options"]["height"] == 5
    assert resources["bars"]["vertical"]["command"] is app.monitor_tree.yview
    assert resources["bars"]["horizontal"]["command"] is app.monitor_tree.xview
    assert resources["scroll_config"]["yscrollcommand"]
    assert resources["scroll_config"]["xscrollcommand"]
    assert resources["tree_grid"]["sticky"] == "ew"


    direction, _ = resources["comboboxes"]
    assert direction["state"] == "readonly"
    app.monitor_mode_var.set(gui.MONITOR_MODE_LABELS[gui.REALTIME])
    assert direction["state"] == "disabled"
    app.monitor_comments.set(True)
    assert direction["state"] == "readonly"
    app.monitor_direction_var.set("从旧到新")
    app.monitor_comments.set(False)
    assert direction["state"] == "disabled"
    assert app.monitor_direction_var.get() == "从旧到新"
    app.monitor_mode_var.set(gui.MONITOR_MODE_LABELS[gui.SCHEDULED])
    assert direction["state"] == "readonly"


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


def test_mapped_window_remains_responsive_during_slow_cleanup():
    import threading

    import pytest
    tk = pytest.importorskip("tkinter")
    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")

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
        root.destroy()
