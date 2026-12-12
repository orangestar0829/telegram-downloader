"""Account-scoped monitor form and table regressions; no Telegram connections."""
import time

import pytest

from tests.test_gui_smoke import _descendants, _tk_root
from tests.test_main_account_switch import _make_app
from tgdl import comment_media, gui, monitor


@pytest.fixture
def desktop(tmp_path, monkeypatch):
    app, secondary = _make_app(tmp_path)
    tk, root = _tk_root()
    from tkinter import ttk

    path = app._account_registry.monitor_path("default")
    monkeypatch.setattr(gui, "save_channels", lambda rows, path=path: monitor.save_channels(rows, path))
    app.root, app.tk, app.ttk = root, tk, ttk
    app.manual_var = tk.StringVar(root)
    app._restore_saved_session = lambda *_: None
    del app._filter_dialog_tree  # Exercise the real refresh and selection bindings.
    try:
        root.geometry("1000x560")
        left = ttk.Frame(root)
        left.pack(side="left", fill="y")
        app._build_channel_sidebar(left)
        app._dialog_rows = app._default_dialog_rows
        app._filter_dialog_tree()
        app._build_monitor_tab(root).pack(fill="both", expand=True)
        root.update()
        yield app, secondary
    finally:
        root.destroy()


def _press(app, window, text):
    next(w for w in _descendants(window) if isinstance(w, app.ttk.Button)
         and w.cget("text") == text).invoke()
    app.root.update()


def test_typing_and_clicking_choose_one_target_and_clear_stale_gallery(desktop):
    app, secondary = desktop

    def click_channel(timestamp):
        x, y, width, height = app.tree.bbox("-10011", "name")
        point = dict(x=x + width // 2, y=y + height // 2, time=timestamp)
        app.tree.event_generate("<ButtonPress-1>", **point)
        app.tree.event_generate("<ButtonRelease-1>", **point)
        app.root.update()

    click_channel(1000)
    assert app._selected_target() == "-10011"
    app._gallery_target = "-10011"
    app.manual_var.set("  @manual_target  ")
    assert app._selected_target() == "@manual_target"
    assert not app.tree.selection() and app._gallery_target is None
    app.dialog_search_var.set("missing")
    app.dialog_search_var.set("")
    app.root.update()
    assert app._selected_target() == "@manual_target"
    app._gallery_target = "@manual_target"
    click_channel(3000)
    assert app._selected_target() == "-10011"
    assert app.manual_var.get() == "" and app._gallery_target is None
    app._filter_dialog_tree()
    app.root.update()
    assert app._selected_target() == "-10011"
    app.manual_var.set("@manual_target")
    app._switch_main_account(secondary.id)
    app.root.update()
    assert app._selected_target() is None


def test_duplicate_add_opens_the_correct_paused_row_in_priority_order(desktop):
    app, _ = desktop
    live = dict(target="-1000000000123", name="A", mode=gui.REALTIME, minutes=17,
                priority=8, batch_size=42, direction="oldest", types="video", peer_id=123,
                enabled=False, include_comments=True, comments_epoch="comments", comments_since=23,
                realtime_epoch="live", realtime_since=12, realtime_backfill=False)
    app._monitored.append(live)
    app._dialog_rows = [(live["target"], "channel", "A", "channel_a")]
    app._monitor_refresh()
    assert app.monitor_tree.get_children() == ("1", "0")
    app.monitor_tree.selection_set("0")
    app.root.update()
    app.manual_var.set("https://t.me/CHANNEL_A")
    win = app._open_monitor_dialog(editing=False)
    assert win.title() == "编辑监控频道"
    assert app.monitor_tree.selection() == ("1",)
    assert app._monitor_form_values() == (17, 8, 42)
    assert app.monitor_comments.get() and app._monitor_form_mode() == gui.REALTIME
    assert app._monitor_types_string() == "video"
    app.monitor_minutes_var.set("18")  # A queued selection event must not reset the draft.
    app.root.update()
    _press(app, win, "保存")
    assert not win.winfo_exists()
    assert len(app._monitored) == 2 and app._monitored[1] == {**live, "minutes": 18}
    assert app._monitor_toggle_button.cget("text") == "启用此频道"


def test_marked_id_without_cache_opens_saved_peer_but_does_not_prove_membership(desktop):
    app, _ = desktop
    app._dialog_rows = []
    saved = dict(target="@channel_a", peer_id=123, minutes=17, enabled=False, types="video")
    app._monitored = [saved]
    app._monitor_refresh()
    app.manual_var.set("-1000000000123")
    win = app._open_monitor_dialog(editing=False)
    assert win.title() == "编辑监控频道"
    assert app.monitor_minutes_var.get() == "17"
    _press(app, win, "取消")
    assert app._monitored == [saved] and not saved["enabled"]
    app.monitor_mode_var.set(gui.MONITOR_MODE_LABELS[gui.REALTIME])
    with pytest.raises(ValueError, match="已加入"):
        app._monitor_candidate("-1000000000123", None)


def test_no_cache_duplicate_save_only_matches_unambiguous_marked_channel_id(tmp_path):
    app, _ = _make_app(tmp_path)
    app._dialog_rows = []
    saved = dict(target="@channel_a", peer_id=123, minutes=17, enabled=False, types="video")
    app._monitored = [saved]
    for other in ("123", "-123", "-1000000000124", "-1000000000_123"):
        assert app._monitor_target_index(app._monitored, other) is None
    app._save_visible_monitors = lambda _: pytest.fail("Duplicate Add must not write")
    warnings = []
    app.messagebox.showwarning = lambda _, text: warnings.append(text)
    app.manual_var.set("-1000000000123")
    assert not app._monitor_add()
    assert "编辑所选" in warnings[-1] and not saved["enabled"]


def test_add_cannot_overwrite_a_row_created_while_the_form_was_open(tmp_path):
    app, secondary = _make_app(tmp_path)
    app._switch_main_account(secondary.id)
    path = app._account_registry.monitor_path(secondary.id)
    saved = {"target": "@newchannel", "enabled": False, "types": "video", "minutes": 32}
    monitor.save_channels([*app._view_monitored, saved], path)
    original = path.read_bytes()
    warnings = []
    app.messagebox.showwarning = lambda _, text: warnings.append(text)
    app.manual_var.set("@NEWCHANNEL")
    assert not app._monitor_add()
    assert "编辑所选" in warnings[-1] and path.read_bytes() == original
    app._sidebar_visible = False
    app.manual_var.set("@different")
    assert not app._monitor_add() and path.read_bytes() == original


def test_open_form_cannot_retarget_after_account_or_channel_change(desktop):
    app, secondary = desktop
    warnings = []
    app.messagebox.showwarning = lambda *args, **kwargs: warnings.append(args)
    app.manual_var.set("@channel_a")
    win = app._open_monitor_dialog(editing=False)
    app.manual_var.set("@channel_b")
    _press(app, win, "保存")
    assert warnings and len(app._monitored) == 1
    app.monitor_tree.selection_set("0")
    win = app._open_monitor_dialog(editing=True)
    app._switch_main_account(secondary.id)
    app.monitor_tree.selection_set("0")
    _press(app, win, "保存")
    assert len(warnings) == 2 and app._visible_monitors()[0]["minutes"] == 10


def test_row_controls_are_scoped_to_the_selected_account_and_remove_directly(desktop):
    app, secondary = desktop
    controls = (app._monitor_edit_button, app._monitor_toggle_button, app._monitor_remove_button)
    assert all(button.instate(["disabled"]) for button in controls)
    app.monitor_tree.selection_set("0")
    app.root.update()
    assert all(not button.instate(["disabled"]) for button in controls)
    assert app._monitor_toggle_button.cget("text") == "暂停此频道"
    app._switch_main_account(secondary.id)
    assert all(button.instate(["disabled"]) for button in controls)
    app.monitor_tree.selection_set("0")
    app.root.update()
    app._monitor_toggle_button.invoke()
    assert not app._view_monitored[0]["enabled"]
    assert app._monitor_toggle_button.cget("text") == "启用此频道"
    app._monitor_toggle_button.invoke()
    assert app._view_monitored[0]["enabled"]
    assert app._monitor_remove_button.cget("text") == "移除监控"
    app._monitor_remove_button.invoke()  # No confirmation or file operation.
    assert all(button.instate(["disabled"]) for button in controls)
    assert not monitor.load_channels(app._account_registry.monitor_path(secondary.id))
    assert app._monitored[0]["enabled"] and app._monitored[0]["target"] == "-10011"


@pytest.mark.parametrize("secondary", [False, True])
def test_comment_scan_uses_active_account_and_current_epoch_only(tmp_path, secondary):
    app, account = _make_app(tmp_path)
    if secondary:
        app._switch_main_account(account.id)
        app._extra_runtimes[account.id].monitoring = True
    item = app._visible_monitors()[0]
    item.update(mode=gui.REALTIME, include_comments=True, comments_epoch="current")
    key = comment_media.monitor_rows([item])[1]["target"]
    due = app._visible_monitor_next()
    due[item["target"]] = 12345
    due[key] = 45678
    if secondary:
        app._monitor_next[key] = 98765

    def label():
        app._monitor_refresh()
        return app.monitor_tree.rows["0"][8]

    assert label() == "评论 " + time.strftime("%H:%M:%S", time.localtime(45678))
    item["comments_epoch"] = "another"
    assert label() == "评论待扫描"
    item["enabled"] = False
    assert label() == "-"
    item.update(enabled=True, include_comments=False)
    assert label() == "-"
    item.update(mode=gui.SCHEDULED, include_comments=True)
    assert label() == time.strftime("%H:%M:%S", time.localtime(12345))
    app._visible_monitor_running = lambda: False
    assert label() == "-"
